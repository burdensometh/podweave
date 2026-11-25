package api

import (
	"net/http"

	"podweave/binding"
)

func (a *App) explainEviction(out http.ResponseWriter, req *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	receipt, err := binding.ExplainEviction(w, req.PathValue("id"))
	respond(out, receipt, err)
}
