package client

import (
	"context"
	"net/http"

	"github.com/mariadb-operator/mariadb-operator/v26/pkg/agent/errors"
	mdbhttp "github.com/mariadb-operator/mariadb-operator/v26/pkg/http"
)

type Binlog struct {
	client *mdbhttp.Client
}

func NewBinlog(client *mdbhttp.Client) *Binlog {
	return &Binlog{
		client: client,
	}
}

func (b *Binlog) ArchiveClosedBinaryLogs(ctx context.Context) error {
	res, err := b.client.Post(ctx, "/api/binlog/archive", nil, nil, nil)
	if err != nil {
		return err
	}
	if res.StatusCode == http.StatusNotFound {
		res.Body.Close()
		return errors.NewError(http.StatusNotFound, "binary log archival endpoint not found in agent")
	}
	return handleResponse(res, nil)
}
