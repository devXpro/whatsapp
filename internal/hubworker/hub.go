package hubworker

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"regexp"

	"github.com/devXpro/family-hub/pkg/contract"
	"github.com/devXpro/family-hub/pkg/contract/requests"
)

// Asker asks the hub for an operation and waits for its result: *requests.Client, the module's side of the hub's
// requests channel.
type Asker interface {
	Do(ctx context.Context, op string, args any) (contract.RequestResult, error)
}

// Why the hub gave no worker. Compare with errors.Is.
var (
	// ErrFull: as many workers run as the hub's admin allows this module.
	ErrFull = errors.New("hubworker: the hub runs as many workers as it may")
	// ErrNoAccess: the person may not use the module now.
	ErrNoAccess = errors.New("hubworker: the person may not use the module")
	// ErrUnavailable: the hub starts none at the moment (an update of the module, a tunnel that is not up, ...).
	ErrUnavailable = errors.New("hubworker: the hub starts no worker now")
	// ErrLost: no answer that can be used came. The hub may have started a worker all the same.
	ErrLost = errors.New("hubworker: the hub's answer was lost")
)

// Hub asks the hub for workers.
type Hub struct{ Asker Asker }

// Created is a worker the hub has just started: the id and the token it opens its links with.
type Created struct{ ID, Token string }

var workerID = regexp.MustCompile(`^w-[0-9a-f]{16}$`)

// tokenBytes is the length of a worker's token before its base64url.
const tokenBytes = 32

// valid tells whether c is an id and a token as the hub makes them. An empty or a short token must never be one a
// link is checked against.
func (c Created) valid() bool {
	raw, err := base64.RawURLEncoding.DecodeString(c.Token)
	return err == nil && len(raw) == tokenBytes && workerID.MatchString(c.ID)
}

// Create asks for a worker for person of account; the hub answers once its container runs.
func (h Hub) Create(ctx context.Context, account, person string) (Created, error) {
	res, err := h.Asker.Do(ctx, contract.OpWorkersCreate, contract.WorkerCreate{Worker: Kind, Account: account,
		Person: person})
	switch {
	case err != nil:
		return Created{}, ErrLost
	case res.OK():
		var out contract.WorkerCreated
		if err := requests.Decode(res, &out); err != nil {
			return Created{}, ErrLost
		}
		c := Created{ID: out.ID, Token: out.Token}
		if !c.valid() {
			return Created{}, ErrLost
		}
		return c, nil
	case res.Error == contract.WorkerErrBusy:
		return Created{}, ErrFull
	case res.Error == contract.WorkerErrNoAccess:
		return Created{}, ErrNoAccess
	case res.Status >= http.StatusInternalServerError && res.Error != contract.WorkerErrUnavailable:
		return Created{}, ErrLost // the hub failed somewhere on the way
	}
	return Created{}, fmt.Errorf("%w (%d %s)", ErrUnavailable, res.Status, safeCode(res.Error))
}

// Delete removes worker id; one that is gone already is no error.
func (h Hub) Delete(ctx context.Context, id string) error {
	res, err := h.Asker.Do(ctx, contract.OpWorkersDelete, contract.WorkerDelete{ID: id})
	if err != nil {
		return ErrLost
	}
	if !res.OK() {
		return fmt.Errorf("%w (%d %s)", ErrUnavailable, res.Status, safeCode(res.Error))
	}
	return nil
}

// List answers the workers of the module that run or are on their way.
func (h Hub) List(ctx context.Context) ([]contract.WorkerInfo, error) {
	res, err := h.Asker.Do(ctx, contract.OpWorkersList, nil)
	if err != nil {
		return nil, ErrLost
	}
	if !res.OK() {
		return nil, fmt.Errorf("%w (%d %s)", ErrUnavailable, res.Status, safeCode(res.Error))
	}
	var out contract.WorkerList
	if err := requests.Decode(res, &out); err != nil {
		return nil, ErrLost
	}
	return out.Workers, nil
}

var errorCode = regexp.MustCompile(`^[a-z_]{1,40}$`)

// safeCode is an error code of the hub's for a log line.
func safeCode(code string) string {
	if errorCode.MatchString(code) {
		return code
	}
	return "other"
}
