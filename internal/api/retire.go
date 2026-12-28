package api

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/platform/kv"
	"github.com/BullionBear/mftiko/internal/platform/state"
)

// RetireInstance permanently retires one agent instance (E12-D033).
//
// The marker in the store, which blocks a registration, and the row are one transaction (E25-D017), and only while that
// instance's AgentRecord is absent: a present record is 409 and writes nothing. The marker is never deleted. A repeat call
// while the agent is still absent is 204.
func (s *Server) RetireInstance(w http.ResponseWriter, r *http.Request, name apiv1.InstanceName) {
	inst := string(name)
	plane, ok := s.cfg.Planes[inst]
	if !ok || inst == state.ControllerInstance ||
		(plane != state.PlaneSTS && plane != state.PlaneMD && plane != state.PlaneTD) {
		s.notFound(w)
		return
	}
	region, err := s.cfg.Topology.RegionOf(inst)
	if err != nil {
		s.notFound(w)
		return
	}
	if !s.available() {
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeRegionUnavailable, "Region Unavailable", "region is unavailable", nil)
		return
	}
	err = s.inTx(r.Context(), func(tx pgx.Tx, w txner) error {
		if _, err := tx.Exec(r.Context(), `
			INSERT INTO retired_instances (instance, plane, region, retired_by, retired_at)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (instance) DO NOTHING`,
			inst, string(plane), region, actorName(r), s.now().UTC()); err != nil {
			return storageErr(err)
		}
		resp, err := txn(r.Context(), w,
			[]kv.Cmp{kv.Compare(kv.Version(state.AgentKey(plane, inst)), "=", 0)},
			[]kv.Op{kv.OpPut(state.RetiredKey(inst), inst)}, nil)
		if err == nil && !resp.Succeeded {
			err = errConflict
		}
		return err
	})
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, errConflict):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeConflict, "Conflict", "agent record is present", nil)
	case errors.Is(err, errRegionUnavailable):
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeRegionUnavailable, "Region Unavailable", "region is unavailable", nil)
	case errors.Is(err, errStorage):
		s.log.Error().Err(err).Str("instance", inst).Msg("retire")
		writeProblem(w, http.StatusServiceUnavailable, apiv1.ErrorCodeStorageUnavailable, "Storage Unavailable", "storage is unavailable", nil)
	default:
		s.log.Error().Err(err).Str("instance", inst).Msg("retire")
		writeProblem(w, http.StatusInternalServerError, apiv1.ErrorCodeInternal, "Internal Server Error", "internal error", nil)
	}
}
