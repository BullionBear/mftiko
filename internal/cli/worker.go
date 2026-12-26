package cli

import (
	"encoding/json"
	"os"
	"strings"

	apiv1 "github.com/BullionBear/mftiko/contract/gen/api/v1"
)

const (
	flagExchange     = "exchange"
	flagWorker       = "worker"
	flagWorkerParams = "worker-params"
)

// builtInWorker is what -worker says for the platform's own TD worker.
const builtInWorker = "none"

func (a *App) exchangeFlag() *string {
	if !a.opt.exchange.set {
		return nil
	}
	return &a.opt.exchange.v
}

// workerFlag reads -worker and -worker-params. Both nil and false when neither was given; builtIn for -worker none.
func (a *App) workerFlag() (w *apiv1.AccountWorkerSelector, builtIn bool, code int) {
	switch {
	case !a.opt.worker.set && a.opt.workerParams.set:
		return nil, false, a.exit("-worker-params needs -worker")
	case !a.opt.worker.set:
		return nil, false, 0
	case a.opt.worker.v == builtInWorker && a.opt.workerParams.set:
		return nil, false, a.exit("-worker none takes no -worker-params")
	case a.opt.worker.v == builtInWorker:
		return nil, true, 0
	}
	repo, ref, ok := splitImage(a.opt.worker.v)
	if !ok {
		return nil, false, a.exit("-worker is REPOSITORY:TAG or REPOSITORY@DIGEST")
	}
	w = &apiv1.AccountWorkerSelector{Repository: repo, Ref: ref}
	if a.opt.workerParams.set {
		b, err := os.ReadFile(a.opt.workerParams.v)
		if err != nil {
			return nil, false, a.exit(err.Error())
		}
		var obj map[string]json.RawMessage
		if json.Unmarshal(b, &obj) != nil || obj == nil {
			return nil, false, a.exit("-worker-params is not a file with a JSON object")
		}
		raw := json.RawMessage(b)
		w.Params = &raw
	}
	return w, false, 0
}

// splitImage splits REPOSITORY@DIGEST and REPOSITORY:TAG. A colon before the last slash is the registry's port.
func splitImage(s string) (repository, ref string, ok bool) {
	if repository, ref, ok = strings.Cut(s, "@"); !ok {
		i := strings.LastIndexByte(s, ':')
		if i < 0 || strings.Contains(s[i:], "/") {
			return "", "", false
		}
		repository, ref = s[:i], s[i+1:]
	}
	return repository, ref, repository != "" && ref != ""
}

func workerText(w *apiv1.AccountWorker) string {
	if w == nil {
		return "built-in"
	}
	return w.Repository + "@" + w.Digest
}

func workerParamsText(w *apiv1.AccountWorker) string {
	if w == nil || w.Params == nil {
		return ""
	}
	return string(*w.Params)
}
