package api

import (
	"context"
	"errors"
	"net/http"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
	"github.com/BullionBear/mftiko/internal/api/users"
)

// Tokens a person makes for their programs (E26-D008). Only somebody who is signed in gets here (ownUser).

func accessToken(t users.Token) apiv1.AccessToken {
	out := apiv1.AccessToken{Id: t.ID, Name: t.Name, CreatedAt: t.CreatedAt.UTC()}
	if t.LastUsedAt != nil {
		at := t.LastUsedAt.UTC()
		out.LastUsedAt = &at
	}
	return out
}

// ListTokens is the caller's tokens, and the names of the static ones, which work too and are changed in the API JSON.
func (s *Server) ListTokens(w http.ResponseWriter, r *http.Request) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	var tokens []users.Token
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		tokens, err = users.Tokens(ctx, db, me.name)
		return err
	})
	if err != nil {
		s.usersUnavailable(w, err)
		return
	}
	out := apiv1.AccessTokenList{Items: []apiv1.AccessToken{}, ConfigTokens: []string{}}
	for _, t := range tokens {
		out.Items = append(out.Items, accessToken(t))
	}
	for _, u := range s.cfg.Users {
		out.ConfigTokens = append(out.ConfigTokens, u.Name)
	}
	writeJSON(w, http.StatusOK, out)
}

// CreateToken makes one and shows it, this once.
func (s *Server) CreateToken(w http.ResponseWriter, r *http.Request) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	var req apiv1.AccessTokenCreate
	if decodeBody(r, &req) != nil {
		badJSON(w)
		return
	}
	var made users.Token
	var secret string
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		made, secret, err = users.NewToken(ctx, db, me.name, req.Name, s.clock())
		return err
	})
	var bad *users.InvalidError
	switch {
	case err == nil:
		writeJSON(w, http.StatusCreated, apiv1.AccessTokenCreated{
			Id: made.ID, Name: made.Name, CreatedAt: made.CreatedAt.UTC(), Token: secret,
		})
	case errors.As(err, &bad):
		writeFields(w, []apiv1.FieldError{{Path: "/" + bad.Field, Reason: bad.Reason}})
	case errors.Is(err, users.ErrExists):
		writeProblem(w, http.StatusConflict, apiv1.ErrorCodeConflict, http.StatusText(http.StatusConflict), "there is a token of this name",
			[]apiv1.FieldError{{Path: "/name", Reason: "is taken"}})
	default:
		s.usersUnavailable(w, err)
	}
}

// RevokeToken deletes one. Other replicas take it for sessionRecheck more.
func (s *Server) RevokeToken(w http.ResponseWriter, r *http.Request, id apiv1.TokenID) {
	me, ok := ownUser(w, r)
	if !ok {
		return
	}
	var name string
	err := s.withUsers(r.Context(), func(ctx context.Context, db users.DB) (err error) {
		name, err = users.DeleteToken(ctx, db, me.name, id)
		return err
	})
	switch {
	case err == nil:
		s.credentials.drop(func(_ string, v credential) bool { return v.name == me.name && v.tokenName == name })
		setAuditResult(w, name) // the path has only its id
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, users.ErrNotFound):
		s.notFound(w)
	default:
		s.usersUnavailable(w, err)
	}
}
