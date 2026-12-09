package sql

import (
	"context"
	"errors"
	"fmt"

	mariadbv1alpha1 "github.com/mariadb-operator/mariadb-operator/v26/api/v1alpha1"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/interfaces"
	"github.com/mariadb-operator/mariadb-operator/v26/pkg/refresolver"
)

var ErrNotWritablePrimary = errors.New("not the writable primary")

func NewPrimaryClientWithMariaDB(ctx context.Context, mariadb interfaces.MariaDBObject, refResolver *refresolver.RefResolver,
	clientOpts ...Opt) (*Client, error) {
	podIndex, err := writablePrimaryPodIndex(mariadb)
	if err != nil {
		return nil, err
	}
	if podIndex == nil {
		return NewClientWithMariaDB(ctx, mariadb, refResolver, clientOpts...)
	}
	client, err := NewInternalClientWithPodIndex(ctx, mariadb.(*mariadbv1alpha1.MariaDB), refResolver, *podIndex, clientOpts...)
	if err != nil {
		return nil, err
	}
	if err := requireWritable(ctx, client); err != nil {
		client.Close()
		return nil, fmt.Errorf("primary Pod index '%d': %w", *podIndex, err)
	}
	return client, nil
}

func writablePrimaryPodIndex(mariadb interfaces.MariaDBObject) (*int, error) {
	mdb, ok := mariadb.(*mariadbv1alpha1.MariaDB)
	if !ok || !mdb.IsReplicationEnabled() {
		return nil, nil
	}
	if mdb.IsSwitchingPrimary() {
		return nil, fmt.Errorf("%w: primary switchover in progress", ErrNotWritablePrimary)
	}
	if mdb.Status.CurrentPrimaryPodIndex == nil {
		return nil, fmt.Errorf("%w: 'status.currentPrimaryPodIndex' is not set", ErrNotWritablePrimary)
	}
	return mdb.Status.CurrentPrimaryPodIndex, nil
}

type readOnlyReporter interface {
	GetReadOnly(ctx context.Context) (bool, error)
}

func requireWritable(ctx context.Context, node readOnlyReporter) error {
	readOnly, err := node.GetReadOnly(ctx)
	if err != nil {
		return fmt.Errorf("error getting read_only: %w", err)
	}
	if readOnly {
		return fmt.Errorf("%w: read_only is enabled", ErrNotWritablePrimary)
	}
	return nil
}
