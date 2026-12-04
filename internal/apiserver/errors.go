package apiserver

import (
	"errors"
	"log"
	"net/http"

	"github.com/kontinue-sh/kontinue/internal/store"
	"github.com/kontinue-sh/kontinue/pkg/protocol"
	"github.com/kontinue-sh/kontinue/pkg/telemetry"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type publicError struct {
	Code    string `json:"code"`
	Message string `json:"error"`
}

type lifecycleProblem struct {
	status int
	body   publicError
}

var (
	errInvalidVolumeMount    = errors.New("volume mount requires a directory name and an absolute guest path")
	invalidVolume            = lifecycleProblem{http.StatusBadRequest, publicError{"invalid_request", "invalid volume ID or mount path"}}
	invalidJSON              = lifecycleProblem{http.StatusBadRequest, publicError{"invalid_request", "request body must be valid JSON"}}
	missingSandboxID         = lifecycleProblem{http.StatusBadRequest, publicError{"invalid_request", "missing sandbox id"}}
	tenantCredentialRequired = lifecycleProblem{http.StatusUnauthorized, publicError{"unauthorized", "tenant credential required"}}
	tenantAuthUnavailable    = lifecycleProblem{http.StatusServiceUnavailable, publicError{"auth_unavailable", "tenant authentication is temporarily unavailable"}}
	invalidSandboxCredential = lifecycleProblem{http.StatusUnauthorized, publicError{"unauthorized", "invalid sandbox credential"}}
	resourceNotFound         = lifecycleProblem{http.StatusNotFound, publicError{"not_found", "resource not found"}}
	templateNotFound         = lifecycleProblem{http.StatusNotFound, publicError{"not_found", "template not found"}}
	sandboxNotFound          = lifecycleProblem{http.StatusNotFound, publicError{"not_found", "sandbox not found"}}
	unknownSandboxAction     = lifecycleProblem{http.StatusNotFound, publicError{"not_found", "unknown sandbox action"}}
	methodNotAllowed         = lifecycleProblem{http.StatusMethodNotAllowed, publicError{"method_not_allowed", "method not allowed"}}
	sandboxAlreadyExists     = lifecycleProblem{http.StatusConflict, publicError{"sandbox_exists", "sandbox ID is already in use"}}
	transitionInProgress     = lifecycleProblem{http.StatusConflict, publicError{"transition_in_progress", "a lifecycle transition is already in progress"}}
	staleExecution           = lifecycleProblem{http.StatusConflict, publicError{"stale_execution", "the execution has changed"}}
	noCarrierCapacity        = lifecycleProblem{http.StatusServiceUnavailable, publicError{"capacity_unavailable", "no Carrier capacity is currently available"}}
	workerUnavailable        = lifecycleProblem{http.StatusServiceUnavailable, publicError{"worker_unavailable", "a worker is temporarily unavailable"}}
	lifecycleInternalError   = lifecycleProblem{http.StatusInternalServerError, publicError{"internal_error", "the lifecycle request could not be completed"}}
)

func writeSandboxDecodeError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, protocol.ErrInvalidEgressPolicy) {
		writeLifecycleError(w, r, err)
		return
	}
	writeProblem(w, r, invalidJSON, err)
}

func writeLifecycleError(w http.ResponseWriter, r *http.Request, err error) {
	writeProblem(w, r, lifecycleErrorProblem(err), err)
}

var errInvalidForkOptions = errors.New("invalid fork options")
var errInvalidSnapshotID = errors.New("invalid snapshot ID")
var errMemoryCheckpointUnavailable = errors.New("snapshot does not contain a memory checkpoint")
var errNoFilesystemLayer = errors.New("snapshot has no compatible filesystem layer")

func lifecycleErrorProblem(err error) lifecycleProblem {
	var forkLimit forkLimitError
	switch {
	case errors.Is(err, errOtherTenant), errors.Is(err, store.ErrNotFound):
		return resourceNotFound
	case errors.Is(err, errMemoryCheckpointUnavailable):
		return lifecycleProblem{http.StatusConflict, publicError{"memory_checkpoint_unavailable", "the snapshot contains no memory checkpoint"}}
	case errors.Is(err, errNoFilesystemLayer):
		return lifecycleProblem{http.StatusConflict, publicError{"filesystem_layer_unavailable", "the snapshot has no filesystem layer for this worker"}}
	case errors.Is(err, protocol.ErrInvalidEgressPolicy):
		return lifecycleProblem{http.StatusBadRequest, publicError{"invalid_egress_policy", "invalid or oversized sandbox egress policy"}}
	case errors.Is(err, errInvalidVolumeMount):
		return invalidVolume
	case errors.Is(err, errFileKeysUnavailable):
		return lifecycleProblem{http.StatusServiceUnavailable, publicError{"signing_unavailable", "signed file access is temporarily unavailable"}}
	case errors.Is(err, errCredential):
		return invalidSandboxCredential
	case errors.Is(err, store.ErrSandboxExists):
		return sandboxAlreadyExists
	case errors.As(err, &forkLimit):
		return lifecycleProblem{http.StatusUnprocessableEntity, publicError{"fork_limit_exceeded", forkLimit.Error()}}
	case errors.Is(err, errInvalidForkOptions):
		return lifecycleProblem{http.StatusBadRequest, publicError{"invalid_fork_options", "invalid fork count or child configuration"}}
	case errors.Is(err, errInvalidSnapshotID):
		return lifecycleProblem{http.StatusBadRequest, publicError{"invalid_snapshot_id", "invalid snapshot ID"}}
	case errors.Is(err, store.ErrSnapshotExists):
		return lifecycleProblem{http.StatusConflict, publicError{"snapshot_exists", "snapshot ID is already in use"}}
	case errors.Is(err, store.ErrVolumeExists):
		return lifecycleProblem{http.StatusConflict, publicError{"volume_exists", "volume ID is already in use"}}
	case errors.Is(err, store.ErrTransitionLocked):
		return transitionInProgress
	case errors.Is(err, store.ErrStaleExecutionFence):
		return staleExecution
	case errors.Is(err, store.ErrNoIdleCarrierSlot):
		return noCarrierCapacity
	case status.Code(err) == codes.Unavailable:
		return workerUnavailable
	default:
		return lifecycleInternalError
	}
}

func writeProblem(w http.ResponseWriter, r *http.Request, problem lifecycleProblem, err error) {
	if err != nil {
		log.Printf("lifecycle request failed method=%q path=%q trace_id=%q status=%d code=%s detail=%q",
			r.Method, r.URL.Path, telemetry.TraceIDFromContext(r.Context()), problem.status, problem.body.Code, err)
	}
	writeJSON(w, problem.status, problem.body)
}
