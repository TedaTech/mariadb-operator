package binlog

import (
	"context"
	"errors"
	"net/http"

	chi "github.com/go-chi/chi/v5"
	"github.com/go-logr/logr"
	agenterrors "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/errors"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/router"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/binlog"
	mdbhttp "github.com/mariadb-operator/mariadb-operator/v26/pkg/http"
)

type ClosedBinaryLogArchiver interface {
	ArchiveClosedBinaryLogs(ctx context.Context) error
}

type BinlogHandler struct {
	archiver       ClosedBinaryLogArchiver
	responseWriter *mdbhttp.ResponseWriter
	logger         *logr.Logger
}

func NewBinlogHandler(archiver ClosedBinaryLogArchiver, responseWriter *mdbhttp.ResponseWriter,
	logger *logr.Logger) router.RouteHandler {
	return &BinlogHandler{
		archiver:       archiver,
		responseWriter: responseWriter,
		logger:         logger,
	}
}

func (h *BinlogHandler) SetupRoutes(router *chi.Mux) {
	router.Route("/binlog", func(r chi.Router) {
		r.Post("/archive", h.ArchiveClosedBinaryLogs)
	})
}

func (h *BinlogHandler) ArchiveClosedBinaryLogs(w http.ResponseWriter, r *http.Request) {
	h.logger.Info("Archiving closed binary logs")

	if err := h.archiver.ArchiveClosedBinaryLogs(r.Context()); err != nil {
		if errors.Is(err, binlog.ErrArchivalNotAllowed) {
			h.responseWriter.Write(w, http.StatusConflict, agenterrors.NewAPIError(err.Error()))
			return
		}
		h.responseWriter.WriteErrorf(w, "error archiving closed binary logs: %v", err)
		return
	}
	h.responseWriter.WriteOK(w, nil)
}
