package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-logr/logr"
	agenterrors "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/errors"
	binloghandler "github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/handler/binlog"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/router"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/binlog"
	mdbhttp "github.com/mariadb-operator/mariadb-operator/v26/pkg/http"
)

type stubClosedBinaryLogArchiver struct {
	archiveErr error
	calls      int
}

func (s *stubClosedBinaryLogArchiver) ArchiveClosedBinaryLogs(ctx context.Context) error {
	s.calls++
	return s.archiveErr
}

func TestArchiveClosedBinaryLogs(t *testing.T) {
	tests := []struct {
		name         string
		archiver     *stubClosedBinaryLogArchiver
		wantErr      bool
		wantHTTPCode int
		wantCalls    int
	}{
		{
			name:      "archived",
			archiver:  &stubClosedBinaryLogArchiver{},
			wantCalls: 1,
		},
		{
			name:         "archival not allowed in this Pod",
			archiver:     &stubClosedBinaryLogArchiver{archiveErr: binlog.ErrArchivalNotAllowed},
			wantErr:      true,
			wantHTTPCode: http.StatusConflict,
			wantCalls:    1,
		},
		{
			name:         "archival failed",
			archiver:     &stubClosedBinaryLogArchiver{archiveErr: errors.New("upload failed")},
			wantErr:      true,
			wantHTTPCode: http.StatusInternalServerError,
			wantCalls:    1,
		},
		{
			name:         "agent without the endpoint",
			archiver:     nil,
			wantErr:      true,
			wantHTTPCode: http.StatusNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logger := logr.Discard()
			var handlers []router.RouteHandler
			if tt.archiver != nil {
				handlers = append(handlers, binloghandler.NewBinlogHandler(tt.archiver, mdbhttp.NewResponseWriter(&logger), &logger))
			}
			server := httptest.NewServer(router.NewRouter(handlers, nil, logger))
			defer server.Close()

			client, err := NewClient(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			err = client.Binlog.ArchiveClosedBinaryLogs(context.Background())

			if tt.wantErr != (err != nil) {
				t.Fatalf("ArchiveClosedBinaryLogs() error = %v, want error %v", err, tt.wantErr)
			}
			if tt.wantErr {
				var apiErr *agenterrors.Error
				if !errors.As(err, &apiErr) || apiErr.HTTPCode != tt.wantHTTPCode {
					t.Errorf("ArchiveClosedBinaryLogs() error = %v, want HTTP code %d", err, tt.wantHTTPCode)
				}
			}
			if tt.archiver != nil && tt.archiver.calls != tt.wantCalls {
				t.Errorf("archiver called %d times, want %d", tt.archiver.calls, tt.wantCalls)
			}
		})
	}
}
