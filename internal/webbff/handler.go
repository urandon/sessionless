// Package webbff implements the same-origin authentication BFF. It owns
// browser cookies and protocol orchestration while delegating provider tokens
// and durable authorization state to narrow ports.
package webbff

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"gitcode.com/urandon/sessionless/internal/attachedworkerux"
	"gitcode.com/urandon/sessionless/internal/buildinfo"
	"gitcode.com/urandon/sessionless/internal/domain"
	"gitcode.com/urandon/sessionless/internal/opssignal"
	"gitcode.com/urandon/sessionless/internal/ports"
	"gitcode.com/urandon/sessionless/internal/sessionapi"
	"gitcode.com/urandon/sessionless/internal/telegramoidc"
	"gitcode.com/urandon/sessionless/internal/webapi"
	"gitcode.com/urandon/sessionless/internal/webcontract"
)

const (
	LoginBindingCookieName         = "__Host-sessionless-login"
	defaultChallengeTTL            = 10 * time.Minute
	defaultIdleTTL                 = 12 * time.Hour
	defaultAbsoluteTTL             = 7 * 24 * time.Hour
	maxRequestBytes                = 64 << 10
	maxAttachedWorkerResponseBytes = 256 << 10
	maxMemberships                 = uint64(200)
)

type Config struct {
	LoginProviders             []LoginProviderConfig
	OpsSignals                 opssignal.Sink
	BaseURL                    string
	ObjectStorageOrigin        string
	AllowLoopbackObjectStorage bool
	Store                      ports.WebAuthStore
	Sessions                   *sessionapi.Service
	API                        *webapi.Service
	RunExplanations            ports.RunExplanationRatedReadStoreV1
	SearchConsents             WebSearchConsentService
	IdentityAccounts           ports.IdentityAccountServiceV2
	AttachedWorkers            AttachedWorkerReadService
	AttachedWorkerControls     AttachedWorkerControlService
	IDs                        ports.IDGenerator
	Clock                      ports.Clock
	Random                     io.Reader
	Logger                     *slog.Logger
	Build                      buildinfo.Info
	ChallengeTTL               time.Duration
	IdleTTL                    time.Duration
	AbsoluteTTL                time.Duration
}

type AttachedWorkerReadService interface {
	List(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerID, uint64) (attachedworkerux.AttachedWorkerListV1, error)
	Get(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerID) (attachedworkerux.AttachedWorkerUXReadModelV1, error)
	Diagnostics(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerID) (attachedworkerux.AttachedWorkerDiagnosticsV1, error)
}

// WebSearchConsentService exposes only the original consent owner's private
// read and immutable decision operations. It cannot create a search request,
// reserve money, mint an egress capability or resume an execution claim.
type WebSearchConsentService interface {
	DiscoverPrivateWebSearchConsent(context.Context, ports.DiscoverPrivateWebSearchConsentRequestV1) (*ports.WebSearchConsentPendingV1, error)
	ReadPrivateWebSearchConsent(context.Context, ports.ReadPrivateWebSearchConsentRequestV1) (ports.WebSearchConsentPrivateViewV1, error)
	DecideWebSearchConsent(context.Context, ports.DecideWebSearchConsentRequestV1) (domain.WebSearchConsentStateV1, error)
}

type AttachedWorkerControlService interface {
	Plan(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerID, attachedworkerux.ActionPlanRequestV1) (attachedworkerux.ActionPlanV1, error)
	Apply(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerID, attachedworkerux.ActionApplyV1) (attachedworkerux.ActionOperationV1, error)
	Operation(context.Context, domain.TenantID, domain.UserID, domain.AttachedWorkerActionOperationID) (attachedworkerux.ActionOperationV1, error)
}

type Handler struct {
	config         Config
	mux            *http.ServeMux
	connectSources string
}

func New(config Config) (*Handler, error) {
	if config.Store == nil || config.IDs == nil || config.Clock == nil {
		return nil, errors.New("web BFF store, ID generator, and clock are required")
	}
	providers, err := validateLoginProviders(config.LoginProviders)
	if err != nil {
		return nil, err
	}
	config.LoginProviders = providers
	if config.Random == nil {
		config.Random = rand.Reader
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.ChallengeTTL <= 0 {
		config.ChallengeTTL = defaultChallengeTTL
	}
	if config.IdleTTL <= 0 {
		config.IdleTTL = defaultIdleTTL
	}
	if config.AbsoluteTTL <= 0 {
		config.AbsoluteTTL = defaultAbsoluteTTL
	}
	if config.ChallengeTTL > defaultChallengeTTL || config.IdleTTL > defaultIdleTTL || config.AbsoluteTTL > defaultAbsoluteTTL {
		return nil, errors.New("web BFF security lifetimes may only be shortened from the documented defaults")
	}
	base, err := url.Parse(config.BaseURL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.Path != "" || base.RawPath != "" || base.RawQuery != "" || base.ForceQuery || base.Opaque != "" || base.Fragment != "" || base.String() != config.BaseURL {
		return nil, errors.New("WEB_BASE_URL must be an HTTPS origin")
	}
	if config.IdentityAccounts != nil {
		bindings := make([]domain.IdentityProviderBindingV2, 0, len(providers))
		for _, provider := range providers {
			bindings = append(bindings, domain.IdentityProviderBindingV2{Provider: provider.Provider, Issuer: provider.issuer(), ClientID: provider.audience(), CallbackURI: config.BaseURL + loginCallbackPath(provider.Provider)})
		}
		if err := config.IdentityAccounts.ValidateLoginBindings(bindings); err != nil {
			return nil, errors.New("identity account service and ordinary login bindings must match exactly")
		}
	}
	objectStorageOrigin, err := validateObjectStorageOrigin(
		config.ObjectStorageOrigin, config.AllowLoopbackObjectStorage,
	)
	if err != nil {
		return nil, err
	}
	if config.API != nil && objectStorageOrigin == "" {
		return nil, errors.New("WEB_OBJECT_STORAGE_ORIGIN is required when the Web API is enabled")
	}
	connectSources := "'self'"
	if objectStorageOrigin != "" {
		connectSources += " " + objectStorageOrigin
	}
	handler := &Handler{config: config, mux: http.NewServeMux(), connectSources: connectSources}
	handler.routes()
	return handler, nil
}

func validateObjectStorageOrigin(raw string, allowLoopbackHTTP bool) (string, error) {
	if raw == "" {
		return "", nil
	}
	if raw != strings.TrimSpace(raw) || strings.Contains(raw, "*") {
		return "", errors.New("WEB_OBJECT_STORAGE_ORIGIN must be one exact origin without wildcards")
	}
	origin, err := url.Parse(raw)
	if err != nil || origin.Host == "" || origin.User != nil || origin.Path != "" ||
		origin.RawPath != "" || origin.RawQuery != "" || origin.Fragment != "" {
		return "", errors.New("WEB_OBJECT_STORAGE_ORIGIN must contain only scheme and authority")
	}
	if origin.Scheme != "https" {
		host := strings.ToLower(origin.Hostname())
		ip := net.ParseIP(host)
		loopback := host == "localhost" || (ip != nil && ip.IsLoopback())
		if origin.Scheme != "http" || !allowLoopbackHTTP || !loopback {
			return "", errors.New("WEB_OBJECT_STORAGE_ORIGIN must use HTTPS outside local loopback development")
		}
	}
	if origin.String() != raw {
		return "", errors.New("WEB_OBJECT_STORAGE_ORIGIN must be a canonical exact origin")
	}
	return raw, nil
}

func (handler *Handler) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	requestID, err := handler.secret("req_", 16)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthStart, opssignal.Unexpected, err)
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("X-Request-ID", requestID)
	w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; connect-src "+handler.connectSources+"; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
	w.Header().Set("Cache-Control", "no-store")
	request = request.WithContext(context.WithValue(request.Context(), requestIDKey{}, requestID))
	response := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
	handler.mux.ServeHTTP(response, request)
	route := request.Pattern
	if route == "" {
		route = "unmatched"
	}
	handler.config.Logger.Info("web request completed",
		"request_id", requestID,
		"method", request.Method,
		"route", route,
		"status", response.status,
	)
}

func (handler *Handler) routes() {
	handler.mux.HandleFunc("GET /healthz", handler.health)
	handler.mux.HandleFunc("GET /readyz", handler.ready)
	handler.mux.HandleFunc("GET /version", handler.version)
	handler.mux.HandleFunc("GET "+webcontract.RouteLoginMethods, handler.loginMethods)
	handler.mux.HandleFunc("POST "+webcontract.RouteLoginProviderStart, handler.startLogin)
	handler.mux.HandleFunc("GET "+webcontract.RouteLoginCallback, handler.loginCallback)
	handler.mux.HandleFunc("GET "+webcontract.RouteOIDCCallback, handler.loginCallback)
	handler.mux.HandleFunc("POST "+webcontract.RouteLogout, handler.logout)
	handler.mux.HandleFunc("GET "+webcontract.RouteMe, handler.me)
	handler.mux.HandleFunc("GET "+webcontract.RouteTenants, handler.tenants)
	handler.mux.HandleFunc("POST "+webcontract.RouteActiveTenant, handler.switchTenant)
	if handler.config.IdentityAccounts != nil {
		handler.mux.HandleFunc("GET "+webcontract.RouteAccountLoginMethods, handler.accountLoginMethods)
		handler.mux.HandleFunc("POST "+webcontract.RouteIdentityOperations, handler.startIdentityOperation)
		handler.mux.HandleFunc("GET "+webcontract.RouteIdentityOperation, handler.identityOperationOutcome)
		handler.mux.HandleFunc("POST "+webcontract.RouteIdentityOperationContinue, handler.continueIdentityOperation)
		handler.mux.HandleFunc("POST "+webcontract.RouteIdentityOperationConfirm, handler.confirmIdentityOperation)
		handler.mux.HandleFunc("POST "+webcontract.RouteIdentityOperationCancel, handler.cancelIdentityOperation)
	}
	if handler.config.Sessions != nil {
		handler.mux.HandleFunc("GET "+webcontract.RouteSessions, handler.listSessions)
		handler.mux.HandleFunc("POST "+webcontract.RouteSessions, handler.createSession)
		handler.mux.HandleFunc("GET "+webcontract.RouteSession, handler.getSession)
		handler.mux.HandleFunc("GET "+webcontract.RouteSessionEvents, handler.listSessionEvents)
		handler.mux.HandleFunc("GET "+webcontract.RouteSessionRuns, handler.listSessionRuns)
		handler.mux.HandleFunc("POST "+webcontract.RouteArchiveSession, handler.setSessionArchived)
	}
	if handler.config.API != nil {
		handler.mux.HandleFunc("POST "+webcontract.RouteSessionMessages, handler.createMessage)
		handler.mux.HandleFunc("GET "+webcontract.RouteSessionCompute, handler.getComputeStatus)
		handler.mux.HandleFunc("POST "+webcontract.RouteUploads, handler.createUpload)
		handler.mux.HandleFunc("POST "+webcontract.RouteUploadCommit, handler.commitUpload)
		handler.mux.HandleFunc("GET "+webcontract.RouteRun, handler.getRun)
		handler.mux.HandleFunc("GET "+webcontract.RouteEventAttachment, handler.downloadAttachment)
		handler.mux.HandleFunc("GET "+webcontract.RouteRunArtifact, handler.downloadRunArtifact)
	}
	if handler.config.AttachedWorkers != nil {
		handler.mux.HandleFunc("GET "+webcontract.RouteAttachedWorkers, handler.listAttachedWorkers)
		handler.mux.HandleFunc("GET "+webcontract.RouteAttachedWorker, handler.getAttachedWorker)
		handler.mux.HandleFunc("GET "+webcontract.RouteAttachedWorkerDiagnostics, handler.getAttachedWorkerDiagnostics)
	}
	if handler.config.RunExplanations != nil {
		handler.mux.HandleFunc("GET "+webcontract.RouteRunExplanation, handler.getRunExplanation)
	}
	if handler.config.SearchConsents != nil {
		handler.mux.HandleFunc("GET "+webcontract.RouteSearchConsent, handler.getSearchConsent)
		handler.mux.HandleFunc("GET "+webcontract.RouteSearchConsentCurrent, handler.getCurrentSearchConsent)
		handler.mux.HandleFunc("POST "+webcontract.RouteSearchConsent, handler.decideSearchConsent)
	}
	if handler.config.AttachedWorkerControls != nil {
		handler.mux.HandleFunc("POST "+webcontract.RouteAttachedWorkerActionPlan, handler.planAttachedWorkerAction)
		handler.mux.HandleFunc("POST "+webcontract.RouteAttachedWorkerActionApply, handler.applyAttachedWorkerAction)
		handler.mux.HandleFunc("GET "+webcontract.RouteAttachedWorkerAction, handler.getAttachedWorkerAction)
	}
}

func (handler *Handler) planAttachedWorkerAction(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if len(request.URL.Query()) != 0 {
		handler.writeError(w, request, domain.ValidationError{Field: "attached_worker_action.query", Reason: "must be empty"})
		return
	}
	var input attachedworkerux.ActionPlanRequestV1
	if err := decodeJSON(request, &input); err != nil || input.Validate() != nil {
		if err == nil {
			err = input.Validate()
		}
		handler.writeError(w, request, err)
		return
	}
	result, err := handler.config.AttachedWorkerControls.Plan(request.Context(), authorization.Session.ActiveTenantID,
		authorization.Session.UserID, domain.AttachedWorkerID(request.PathValue("worker_id")), input)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) applyAttachedWorkerAction(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if len(request.URL.Query()) != 0 {
		handler.writeError(w, request, domain.ValidationError{Field: "attached_worker_action.query", Reason: "must be empty"})
		return
	}
	var input attachedworkerux.ActionApplyV1
	if err := decodeJSON(request, &input); err != nil || input.Validate() != nil {
		if err == nil {
			err = input.Validate()
		}
		handler.writeError(w, request, err)
		return
	}
	result, err := handler.config.AttachedWorkerControls.Apply(request.Context(), authorization.Session.ActiveTenantID,
		authorization.Session.UserID, domain.AttachedWorkerID(request.PathValue("worker_id")), input)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) getAttachedWorkerAction(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if len(request.URL.Query()) != 0 {
		handler.writeError(w, request, domain.ValidationError{Field: "attached_worker_action.query", Reason: "must be empty"})
		return
	}
	result, err := handler.config.AttachedWorkerControls.Operation(request.Context(), authorization.Session.ActiveTenantID,
		authorization.Session.UserID, domain.AttachedWorkerActionOperationID(request.PathValue("operation_id")))
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) listAttachedWorkers(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	query, err := attachedWorkerListQuery(request)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	result, err := handler.config.AttachedWorkers.List(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		query.AfterWorkerID, query.Limit,
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) getAttachedWorker(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if len(request.URL.Query()) != 0 {
		handler.writeError(w, request, domain.ValidationError{Field: "attached_worker.query", Reason: "must be empty"})
		return
	}
	result, err := handler.config.AttachedWorkers.Get(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.AttachedWorkerID(request.PathValue("worker_id")),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) getAttachedWorkerDiagnostics(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if len(request.URL.Query()) != 0 {
		handler.writeError(w, request, domain.ValidationError{Field: "attached_worker_diagnostics.query", Reason: "must be empty"})
		return
	}
	result, err := handler.config.AttachedWorkers.Diagnostics(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.AttachedWorkerID(request.PathValue("worker_id")),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeBoundedJSON(w, request, result, maxAttachedWorkerResponseBytes)
}

func (handler *Handler) listSessions(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	status := domain.SessionStatus(request.URL.Query().Get("status"))
	if status == "" {
		status = domain.SessionActive
	}
	query := webcontract.SessionListQuery{
		Cursor: request.URL.Query().Get("cursor"), Limit: queryLimit(request, 50), Status: status,
	}
	if err := query.Validate(); err != nil {
		handler.writeError(w, request, err)
		return
	}
	page, err := handler.config.Sessions.List(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		query.Status, query.Cursor, query.Limit,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionRead, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	items := make([]webcontract.SessionSummary, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, sessionSummary(item))
	}
	handler.writeJSONConditional(w, request, webcontract.Page[webcontract.SessionSummary]{
		Items: items, NextCursor: page.NextCursor,
	}, pollAfterSessions(items))
}

func (handler *Handler) createSession(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var input webcontract.CreateSessionRequest
	if err := decodeJSON(request, &input); err != nil || input.Validate() != nil {
		if err == nil {
			err = input.Validate()
		}
		handler.writeError(w, request, err)
		return
	}
	session, created, err := handler.config.Sessions.Create(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID, input.IdempotencyKey,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionWrite, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	handler.writeJSON(w, status, webcontract.SessionSummary{
		SessionID: session.ID, Status: session.Status, LastSeq: session.LastEventSequence,
		CreatedAt: session.CreatedAt, UpdatedAt: session.UpdatedAt, ArchivedAt: session.ArchivedAt,
	})
}

func (handler *Handler) getSession(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	record, err := handler.config.Sessions.Get(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")),
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionRead, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	summary := sessionSummary(record)
	handler.writeJSONConditional(w, request, summary, pollAfterRun(summary.CurrentRun))
}

func (handler *Handler) listSessionEvents(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	afterSequence, err := optionalUint64(request, "after_sequence")
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	query := webcontract.EventListQuery{
		Cursor: request.URL.Query().Get("cursor"), AfterSequence: afterSequence,
		Limit: queryLimit(request, 50),
	}
	if err := query.Validate(); err != nil {
		handler.writeError(w, request, err)
		return
	}
	var page sessionapi.Page[sessionapi.Event]
	if query.AfterSequence != nil {
		page, err = handler.config.Sessions.HistoryAfter(
			request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
			domain.SessionID(request.PathValue("session_id")), *query.AfterSequence, query.Limit,
		)
	} else {
		page, err = handler.config.Sessions.History(
			request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
			domain.SessionID(request.PathValue("session_id")), query.Cursor, query.Limit,
		)
	}
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionRead, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	items := make([]webcontract.SessionEvent, 0, len(page.Items))
	for _, item := range page.Items {
		projected, err := projectEvent(item)
		if err != nil {
			handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionRead, opssignal.Store, err)
			handler.writeError(w, request, err)
			return
		}
		items = append(items, projected)
	}
	handler.writeJSONConditional(w, request, webcontract.Page[webcontract.SessionEvent]{
		Items: items, NextCursor: page.NextCursor,
	}, 0)
}

func (handler *Handler) listSessionRuns(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	query := webcontract.RunListQuery{
		Cursor: request.URL.Query().Get("cursor"), Limit: queryLimit(request, 50),
	}
	if err := query.Validate(); err != nil {
		handler.writeError(w, request, err)
		return
	}
	page, err := handler.config.Sessions.Runs(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")), query.Cursor, query.Limit,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionRead, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	items := make([]webcontract.Run, 0, len(page.Items))
	for _, record := range page.Items {
		items = append(items, projectRun(record.Run, record.Provider))
	}
	handler.writeJSONConditional(w, request, webcontract.Page[webcontract.Run]{
		Items: items, NextCursor: page.NextCursor,
	}, pollAfterRuns(items))
}

func (handler *Handler) bindFrontend(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var input webcontract.BindFrontendRequest
	if err := decodeJSON(request, &input); err != nil {
		handler.writeError(w, request, err)
		return
	}
	if err := input.Validate(); err != nil {
		handler.writeError(w, request, err)
		return
	}
	binding, err := handler.config.Sessions.BindFrontend(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		input.Frontend, input.ExternalConversationID, input.SessionID, input.ExpectedRevision,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionWrite, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	status := http.StatusOK
	if binding.Revision == 1 && input.ExpectedRevision == 0 {
		status = http.StatusCreated
	}
	handler.writeJSON(w, status, webcontract.FrontendBinding{
		BindingID: binding.ID, Frontend: binding.Frontend,
		ExternalConversationID: binding.ExternalConversationID, SessionID: binding.SessionID,
		Revision: binding.Revision, CreatedAt: binding.CreatedAt, UpdatedAt: binding.UpdatedAt,
	})
}

func (handler *Handler) setSessionArchived(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var input webcontract.ArchiveSessionRequest
	if err := decodeJSON(request, &input); err != nil || input.Validate() != nil {
		if err == nil {
			err = input.Validate()
		}
		handler.writeError(w, request, err)
		return
	}
	session, err := handler.config.Sessions.SetArchived(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")), input.Archived, input.IdempotencyKey,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebSessionFailure, opssignal.SessionWrite, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, webcontract.SessionSummary{
		SessionID: session.ID, Status: session.Status, LastSeq: session.LastEventSequence,
		CreatedAt: session.CreatedAt, UpdatedAt: session.UpdatedAt, ArchivedAt: session.ArchivedAt,
	})
}

func (handler *Handler) createUpload(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var input webcontract.CreateUploadIntentRequest
	if err := decodeJSON(request, &input); err != nil {
		handler.writeError(w, request, err)
		return
	}
	response, created, err := handler.config.API.CreateUpload(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID, input,
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	handler.writeJSON(w, status, response)
}

func (handler *Handler) commitUpload(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	pathID := domain.UploadIntentID(request.PathValue("upload_id"))
	var input webcontract.CommitUploadRequest
	if err := decodeJSON(request, &input); err != nil {
		handler.writeError(w, request, err)
		return
	}
	if err := input.Validate(pathID); err != nil {
		handler.writeError(w, request, err)
		return
	}
	intent, err := handler.config.API.CommitUpload(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID, pathID,
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, webcontract.UploadCommitResponse{
		UploadID: intent.ID, Name: intent.Name, MediaType: intent.MediaType, Size: intent.ExpectedSize,
	})
}

func (handler *Handler) createMessage(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionWrite)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var input webcontract.CreateMessageRequest
	if err := decodeJSON(request, &input); err != nil {
		handler.writeError(w, request, err)
		return
	}
	response, err := handler.config.API.SubmitMessage(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")), input,
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	status := http.StatusOK
	if response.Created {
		status = http.StatusCreated
	}
	if !response.Compute.Quota.Valid() || response.Compute.Quota == domain.ProviderQuotaUnknown {
		w.Header().Set("Retry-After", "5")
	} else {
		w.Header().Set("Retry-After", "2")
	}
	handler.writeJSON(w, status, response)
}

func (handler *Handler) getComputeStatus(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	response, err := handler.config.API.ComputeStatus(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, response)
}

func (handler *Handler) getRun(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	record, err := handler.config.API.GetRun(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.RunID(request.PathValue("run_id")),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	run := projectRun(record.Run, record.Provider)
	handler.writeJSONConditional(w, request, run, pollAfterRun(&run))
}

func (handler *Handler) downloadAttachment(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	sequence, err := strconv.ParseUint(request.PathValue("sequence"), 10, 64)
	if err != nil {
		handler.writeError(w, request, domain.ValidationError{Field: "sequence", Reason: "must be an unsigned integer"})
		return
	}
	index, err := strconv.ParseUint(request.PathValue("index"), 10, 32)
	if err != nil {
		handler.writeError(w, request, domain.ValidationError{Field: "index", Reason: "must be an unsigned integer"})
		return
	}
	capability, err := handler.config.API.DownloadAttachment(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")), sequence, uint32(index),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, webcontract.DownloadCapabilityResponse{
		Method: capability.Method, URL: capability.URL, Headers: capability.Headers, ExpiresAt: capability.ExpiresAt,
	})
}

func (handler *Handler) downloadRunArtifact(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	index, err := strconv.ParseUint(request.PathValue("index"), 10, 32)
	if err != nil {
		handler.writeError(w, request, domain.ValidationError{Field: "index", Reason: "must be an unsigned integer"})
		return
	}
	response, err := handler.config.API.DownloadRunArtifact(
		request.Context(), authorization.Session.ActiveTenantID, authorization.Session.UserID,
		domain.SessionID(request.PathValue("session_id")),
		domain.RunID(request.PathValue("run_id")),
		domain.ArtifactManifestID(request.PathValue("manifest_id")),
		uint32(index),
	)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, response)
}

func (handler *Handler) health(w http.ResponseWriter, _ *http.Request) {
	handler.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (handler *Handler) ready(w http.ResponseWriter, _ *http.Request) {
	handler.writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (handler *Handler) version(w http.ResponseWriter, _ *http.Request) {
	handler.writeJSON(w, http.StatusOK, handler.config.Build)
}

func (handler *Handler) startLogin(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Referrer-Policy", "no-referrer")
	provider, enabled := handler.loginConfig(domain.IdentityProvider(request.PathValue("provider")))
	if !enabled {
		http.NotFound(w, request)
		return
	}
	origins := request.Header.Values("Origin")
	media, params, mediaErr := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if len(origins) != 1 || origins[0] != handler.config.BaseURL || mediaErr != nil || media != "application/x-www-form-urlencoded" || len(params) > 1 || len(params) == 1 && !strings.EqualFold(params["charset"], "utf-8") || request.URL.RawQuery != "" || request.URL.ForceQuery {
		handler.writeLoginFailure(w, request, "invalid_login_request", webcontract.ErrorAccessDenied, "The login request is invalid.", nil, "")
		return
	}
	if request.Body == nil {
		request.Body = http.NoBody
	}
	request.Body = http.MaxBytesReader(w, request.Body, maxRequestBytes)
	if request.ParseForm() != nil || len(request.PostForm) > 1 || len(request.PostForm["return_to"]) > 1 {
		handler.writeLoginFailure(w, request, "invalid_login_request", webcontract.ErrorInvalidRequest, "The login request is invalid.", nil, "")
		return
	}
	for key := range request.PostForm {
		if key != "return_to" {
			handler.writeLoginFailure(w, request, "invalid_login_request", webcontract.ErrorInvalidRequest, "The login request is invalid.", nil, "")
			return
		}
	}
	start := webcontract.OIDCStartRequest{ReturnTo: request.PostForm.Get("return_to")}
	if err := start.Validate(); err != nil {
		handler.writeLoginFailure(w, request, "invalid_login_request", webcontract.ErrorInvalidRequest, "The login request is invalid.", nil, "")
		return
	}
	if start.ReturnTo == "" {
		start.ReturnTo = "/"
	}
	state, err := handler.secret("state_", 32)
	if err != nil {
		handler.writeLoginError(w, request, "challenge_generation_failed", err, nil, "")
		return
	}
	browserBinding, err := handler.secret("binding_", 32)
	if err != nil {
		handler.writeLoginError(w, request, "challenge_generation_failed", err, nil, "")
		return
	}
	verifier, err := handler.secret("pkce_", 32)
	if err != nil {
		handler.writeLoginError(w, request, "challenge_generation_failed", err, nil, "")
		return
	}
	nonce := ""
	if provider.Provider == domain.IdentityProviderTelegram {
		nonce, err = handler.secret("nonce_", 32)
		if err != nil {
			handler.writeLoginError(w, request, "challenge_generation_failed", err, nil, "")
			return
		}
	}
	now := handler.config.Clock.Now().UTC()
	challenge := domain.OIDCLoginChallenge{
		Provider: provider.Provider, Issuer: provider.issuer(), Audience: provider.audience(),
		StateDigest: domain.DigestSecret(state), BrowserBindingDigest: domain.DigestSecret(browserBinding),
		PKCEVerifier: verifier, Nonce: nonce, RedirectPath: start.ReturnTo,
		CreatedAt: now, ExpiresAt: now.Add(handler.config.ChallengeTTL),
	}
	if err := handler.config.Store.CreateLoginChallenge(request.Context(), challenge); err != nil {
		handler.writeLoginError(w, request, "challenge_persistence_failed", err, nil, "")
		return
	}
	digest := sha256.Sum256([]byte(verifier))
	var authorizationURL string
	if provider.Provider == domain.IdentityProviderYandex {
		authorizationURL, err = provider.OAuthProvider.AuthorizationURL(request.Context(), ports.OAuthAuthorizationRequest{
			RedirectURI: handler.config.BaseURL + loginCallbackPath(provider.Provider), State: state, CodeChallenge: base64.RawURLEncoding.EncodeToString(digest[:]),
		})
	} else {
		authorizationURL, err = provider.OIDCProvider.AuthorizationURL(request.Context(), ports.OIDCAuthorizationRequest{
			Provider: domain.IdentityProviderTelegram, RedirectURI: handler.config.BaseURL + loginCallbackPath(provider.Provider),
			State: state, Nonce: nonce, CodeChallenge: base64.RawURLEncoding.EncodeToString(digest[:]),
			Scopes: []string{"openid", "profile"},
		})
	}
	if err != nil {
		handler.writeLoginError(w, request, "provider_authorization_failed", err, nil, "")
		return
	}
	http.SetCookie(w, loginBindingCookie(browserBinding, handler.config.ChallengeTTL))
	w.Header().Set("Location", authorizationURL)
	w.WriteHeader(http.StatusSeeOther)
}

func (handler *Handler) loginCallback(w http.ResponseWriter, request *http.Request) {
	w.Header().Set("Referrer-Policy", "no-referrer")
	if handler.config.IdentityAccounts != nil {
		// One original deadline covers stored-purpose lookup, committed consume,
		// provider exchange and proof recording. No stage can renew it.
		ctx, cancel := context.WithTimeout(request.Context(), identityAccountTimeout)
		defer cancel()
		request = request.WithContext(ctx)
		if handler.dispatchIdentityCallback(w, request) {
			return
		}
	}
	http.SetCookie(w, clearCookie(LoginBindingCookieName, true))
	callback := webcontract.OIDCCallback{
		Code: request.URL.Query().Get("code"), State: request.URL.Query().Get("state"),
		Error: request.URL.Query().Get("error"), ErrorDescription: request.URL.Query().Get("error_description"),
	}
	if err := callback.Validate(); err != nil {
		handler.writeCallbackFailure(w, request, "invalid_callback", nil, "")
		return
	}
	bindingCookie, err := request.Cookie(LoginBindingCookieName)
	if err != nil || bindingCookie.Value == "" {
		handler.writeCallbackFailure(w, request, "browser_binding_missing", nil, "")
		return
	}
	now := handler.config.Clock.Now().UTC()
	challenge, err := handler.config.Store.ConsumeLoginChallenge(
		request.Context(), domain.DigestSecret(callback.State), bindingCookie.Value, now,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthChallenge, opssignal.Store, err)
		handler.writeCallbackFailure(w, request, "login_challenge_rejected", nil, "")
		return
	}
	provider, enabled := handler.loginConfig(loginCallbackProvider(request.URL.Path))
	if !enabled || !handler.matchesLoginBinding(provider, challenge, request.URL.Path) {
		handler.writeCallbackFailure(w, request, "login_provider_binding_rejected", nil, "")
		return
	}
	if callback.Error != "" {
		handler.writeCallbackFailure(w, request, "provider_denied", nil, "")
		return
	}
	verifiedSubject, err := handler.exchangeLogin(request.Context(), provider, callback.Code, challenge, now)
	if err != nil || verifiedSubject.Validate() != nil || verifiedSubject.Provider != provider.Provider {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthProvider, opssignal.Provider, err)
		handler.writeCallbackFailure(w, request, "provider_verification_failed", nil, "")
		return
	}
	candidate, err := handler.config.IDs.NewID(request.Context(), ports.IDUser)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthIdentity, opssignal.Unexpected, err)
		handler.writeCallbackFailure(w, request, "user_id_generation_failed", &verifiedSubject, "")
		return
	}
	identity, _, err := handler.config.Store.ResolveOrCreateExternalIdentity(
		request.Context(),
		verifiedSubject,
		domain.UserID(candidate), now,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthIdentity, opssignal.Store, err)
		handler.writeCallbackFailure(w, request, "identity_resolution_failed", &verifiedSubject, "")
		return
	}
	memberships, err := handler.activeMemberships(request.Context(), identity.UserID)
	if err != nil {
		handler.writeCallbackFailure(w, request, "membership_lookup_failed", &identity.Subject, identity.UserID)
		return
	}
	if len(memberships) == 0 {
		handler.writeCallbackFailure(w, request, "membership_missing", &identity.Subject, identity.UserID)
		return
	}
	rawSession, rawCSRF, session, err := handler.newSession(identity, memberships[0], now)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Unexpected, err)
		handler.writeCallbackFailure(w, request, "session_generation_failed", &identity.Subject, identity.UserID)
		return
	}
	if err := handler.config.Store.CreateWebSession(request.Context(), session); err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
		handler.writeCallbackFailure(w, request, "session_persistence_failed", &identity.Subject, identity.UserID)
		return
	}
	handler.setSessionCookies(w, rawSession, rawCSRF)
	opssignal.Emit(request.Context(), handler.config.OpsSignals, opssignal.WebAuthSuccess, opssignal.AuthSession, opssignal.None)
	w.Header().Set("Location", challenge.RedirectPath)
	w.WriteHeader(http.StatusSeeOther)
}

func (handler *Handler) matchesLoginBinding(provider LoginProviderConfig, challenge domain.OIDCLoginChallenge, callbackPath string) bool {
	return challenge.Validate() == nil && challenge.Provider == provider.Provider && callbackPath == loginCallbackPath(provider.Provider) && challenge.Issuer == provider.issuer() && challenge.Audience == provider.audience()
}
func (handler *Handler) exchangeLogin(ctx context.Context, provider LoginProviderConfig, code string, challenge domain.OIDCLoginChallenge, now time.Time) (domain.ExternalSubject, error) {
	redirect := handler.config.BaseURL + loginCallbackPath(provider.Provider)
	if provider.Provider == domain.IdentityProviderYandex {
		return provider.OAuthProvider.ExchangeAndVerify(ctx, ports.OAuthTokenRequest{Code: code, RedirectURI: redirect, PKCEVerifier: challenge.PKCEVerifier})
	}
	claims, err := provider.OIDCProvider.ExchangeAndVerify(ctx, ports.OIDCTokenRequest{Provider: domain.IdentityProviderTelegram, Code: code, RedirectURI: redirect, PKCEVerifier: challenge.PKCEVerifier, ExpectedNonce: challenge.Nonce, Policy: provider.OIDCPolicy, Now: now})
	if err != nil {
		return domain.ExternalSubject{}, err
	}
	if err := claims.Verify(provider.OIDCPolicy, challenge.Nonce, now); err != nil {
		return domain.ExternalSubject{}, err
	}
	return domain.ExternalSubject{Provider: domain.IdentityProviderTelegram, Subject: claims.Subject}, nil
}

func (handler *Handler) me(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	identity, err := handler.identityResponse(request.Context(), authorization.Session)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, identity)
}

func (handler *Handler) tenants(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorize(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	identity, err := handler.identityResponse(request.Context(), authorization.Session)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, webcontract.Page[webcontract.TenantSummary]{Items: identity.Tenants})
}

func (handler *Handler) switchTenant(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var selection webcontract.SelectTenantRequest
	if err := decodeJSON(request, &selection); err != nil || selection.Validate() != nil {
		handler.writeFailure(w, request, webcontract.ErrorInvalidRequest, "The tenant selection is invalid.")
		return
	}
	memberships, err := handler.activeMemberships(request.Context(), authorization.Session.UserID)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	var selected *domain.TenantMembership
	for index := range memberships {
		if memberships[index].TenantID == selection.TenantID {
			selected = &memberships[index]
			break
		}
	}
	if selected == nil {
		handler.writeFailure(w, request, webcontract.ErrorAccessDenied, "The selected tenant is not available.")
		return
	}
	now := handler.config.Clock.Now().UTC()
	identity := domain.ExternalIdentity{
		Subject: authorization.Session.AuthenticatedSubject, UserID: authorization.Session.UserID,
		CreatedAt: authorization.Session.IssuedAt, UpdatedAt: now,
	}
	rawSession, rawCSRF, next, err := handler.newSession(identity, *selected, now)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	rotated, err := handler.config.Store.SwitchTenant(
		request.Context(), authorization.Session.SessionDigest, next, selection.TenantID, now,
	)
	if err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	handler.setSessionCookies(w, rawSession, rawCSRF)
	if handler.config.IdentityAccounts != nil {
		// Successful rotation invalidated the original operation's session.
		// Discard only its browser binding; do not invent cancellation/erasure.
		http.SetCookie(w, clearCookie(identityOperationCookieName, true))
	}
	response, err := handler.identityResponse(request.Context(), rotated.Session)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	handler.writeJSON(w, http.StatusOK, response)
}

func (handler *Handler) logout(w http.ResponseWriter, request *http.Request) {
	authorization, err := handler.authorizeMutation(request, domain.TenantPermissionRead)
	if err != nil {
		handler.writeError(w, request, err)
		return
	}
	if err := handler.config.Store.RevokeWebSession(
		request.Context(), authorization.Session.SessionDigest, handler.config.Clock.Now().UTC(),
	); err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
		handler.writeError(w, request, err)
		return
	}
	http.SetCookie(w, clearCookie(webcontract.SessionCookieName, true))
	http.SetCookie(w, clearCookie(webcontract.CSRFCookieName, false))
	if handler.config.IdentityAccounts != nil {
		// Revoke returned successfully. Unknown replies above must not clear
		// this binding or claim a terminal operation result.
		http.SetCookie(w, clearCookie(identityOperationCookieName, true))
	}
	w.WriteHeader(http.StatusNoContent)
}

func (handler *Handler) authorize(request *http.Request, permission domain.TenantPermission) (ports.WebAuthorization, error) {
	cookie, err := request.Cookie(webcontract.SessionCookieName)
	if err != nil || cookie.Value == "" {
		return ports.WebAuthorization{}, domain.ErrWebSessionRevoked
	}
	authorization, err := handler.config.Store.AuthorizeWebSession(
		request.Context(), domain.DigestSecret(cookie.Value), permission, handler.config.Clock.Now().UTC(),
	)
	handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
	return authorization, err
}

func (handler *Handler) authorizeMutation(request *http.Request, permission domain.TenantPermission) (ports.WebAuthorization, error) {
	authorization, err := handler.authorize(request, permission)
	if err != nil {
		return authorization, err
	}
	csrfCookie, err := request.Cookie(webcontract.CSRFCookieName)
	presented := request.Header.Get(webcontract.CSRFHeaderName)
	if err != nil || presented == "" || subtle.ConstantTimeCompare([]byte(csrfCookie.Value), []byte(presented)) != 1 {
		return ports.WebAuthorization{}, handler.rejectCSRF(request, authorization, "cookie_header_mismatch")
	}
	if err := webcontract.ValidateMutationSecurity(
		handler.config.BaseURL, request.Header.Get("Origin"), presented,
		authorization.Session.CSRFTokenDigest,
	); err != nil {
		return ports.WebAuthorization{}, handler.rejectCSRF(request, authorization, "origin_or_session_digest_mismatch")
	}
	return authorization, nil
}

func (handler *Handler) rejectCSRF(request *http.Request, authorization ports.WebAuthorization, reason string) error {
	event := handler.securityEvent(request, domain.WebSecurityCSRFRejected, reason,
		&authorization.Session.AuthenticatedSubject, authorization.Session.ActiveTenantID,
		authorization.Session.UserID, authorization.Session.MembershipSecurityVersion)
	if err := handler.config.Store.RecordWebSecurityEvent(request.Context(), event); err != nil {
		handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
		return err
	}
	return errCSRF
}

func (handler *Handler) activeMemberships(ctx context.Context, userID domain.UserID) ([]domain.TenantMembership, error) {
	memberships, err := handler.config.Store.ListTenantMemberships(ctx, userID, maxMemberships)
	if err != nil {
		handler.observeFailure(ctx, opssignal.WebAuthFailure, opssignal.AuthMembership, opssignal.Store, err)
		return nil, err
	}
	active := memberships[:0]
	for _, membership := range memberships {
		if membership.Status == domain.TenantMembershipActive {
			active = append(active, membership)
		}
	}
	return active, nil
}

func (handler *Handler) identityResponse(ctx context.Context, session domain.WebSession) (webcontract.Identity, error) {
	memberships, err := handler.activeMemberships(ctx, session.UserID)
	if err != nil {
		return webcontract.Identity{}, err
	}
	tenants := make([]webcontract.TenantSummary, 0, len(memberships))
	for _, membership := range memberships {
		tenants = append(tenants, webcontract.TenantSummary{
			TenantID: membership.TenantID, Role: membership.Role,
			Active: membership.TenantID == session.ActiveTenantID,
		})
	}
	return webcontract.Identity{UserID: session.UserID, Provider: string(session.AuthenticatedSubject.Provider), Tenants: tenants}, nil
}

func (handler *Handler) newSession(
	identity domain.ExternalIdentity,
	membership domain.TenantMembership,
	now time.Time,
) (rawSession string, rawCSRF string, session domain.WebSession, err error) {
	rawSession, err = handler.secret("session_", 32)
	if err != nil {
		return "", "", session, err
	}
	rawCSRF, err = handler.secret("csrf_", 32)
	if err != nil {
		return "", "", session, err
	}
	session = domain.WebSession{
		SessionDigest: domain.DigestSecret(rawSession), CSRFTokenDigest: domain.DigestSecret(rawCSRF),
		UserID: identity.UserID, ActiveTenantID: membership.TenantID,
		AuthenticatedSubject: identity.Subject, MembershipSecurityVersion: membership.SecurityVersion,
		IssuedAt: now, LastSeenAt: now, IdleExpiresAt: now.Add(handler.config.IdleTTL),
		AbsoluteExpiresAt: now.Add(handler.config.AbsoluteTTL),
	}
	return rawSession, rawCSRF, session, session.Validate()
}

func (handler *Handler) setSessionCookies(w http.ResponseWriter, rawSession, rawCSRF string) {
	http.SetCookie(w, webcontract.SessionCookie(rawSession, handler.config.AbsoluteTTL))
	http.SetCookie(w, webcontract.CSRFCookie(rawCSRF, handler.config.AbsoluteTTL))
}

func (handler *Handler) secret(prefix string, bytes int) (string, error) {
	value := make([]byte, bytes)
	if _, err := io.ReadFull(handler.config.Random, value); err != nil {
		return "", errors.New("secure random source failed")
	}
	return prefix + base64.RawURLEncoding.EncodeToString(value), nil
}

func (handler *Handler) writeError(w http.ResponseWriter, request *http.Request, err error) {
	switch {
	case errors.Is(err, errCSRF):
		handler.writeFailure(w, request, webcontract.ErrorCSRFFailed, "The mutation security check failed.")
	case errors.Is(err, errRequestTooLarge):
		handler.writeFailure(w, request, webcontract.ErrorPayloadTooLarge, "The request body exceeds the configured limit.")
	case errors.Is(err, domain.ErrWebSessionExpired), errors.Is(err, domain.ErrWebSessionRevoked):
		handler.writeFailure(w, request, webcontract.ErrorUnauthenticated, "Authentication is required.")
	case errors.Is(err, sessionapi.ErrSessionUnavailable):
		handler.writeFailure(w, request, webcontract.ErrorNotFound, "The requested session is not available.")
	case errors.Is(err, webapi.ErrResourceUnavailable):
		handler.writeFailure(w, request, webcontract.ErrorNotFound, "The requested resource is not available.")
	case errors.Is(err, attachedworkerux.ErrNotFound):
		handler.writeFailure(w, request, webcontract.ErrorNotFound, "The requested attached worker is not available.")
	case errors.Is(err, attachedworkerux.ErrInvalidRequest):
		handler.writeFailure(w, request, webcontract.ErrorInvalidRequest, "The attached worker request is invalid.")
	case errors.Is(err, attachedworkerux.ErrBackend):
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The attached worker view is temporarily unavailable.")
	case errors.Is(err, attachedworkerux.ErrActionNotFound):
		handler.writeFailure(w, request, webcontract.ErrorNotFound, "The requested attached worker action is not available.")
	case errors.Is(err, attachedworkerux.ErrActionInvalid):
		handler.writeFailure(w, request, webcontract.ErrorInvalidRequest, "The attached worker action request is invalid.")
	case errors.Is(err, attachedworkerux.ErrActionUnavailable), errors.Is(err, attachedworkerux.ErrActionConflict), errors.Is(err, attachedworkerux.ErrActionExpired):
		handler.writeFailure(w, request, webcontract.ErrorConflict, "The attached worker action conflicts with current state.")
	case errors.Is(err, attachedworkerux.ErrActionBackend):
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The attached worker action service is temporarily unavailable.")
	case errors.Is(err, domain.ErrSessionMutationConflict), errors.Is(err, domain.ErrEventIdempotencyConflict):
		handler.writeFailure(w, request, webcontract.ErrorConflict, "The idempotency key conflicts with an earlier session mutation.")
	case errors.Is(err, webapi.ErrComputeUnavailable):
		handler.writeFailure(w, request, webcontract.ErrorConflict, "Exactly one compute connection must be configured before sending a message.")
	case errors.Is(err, webapi.ErrLocalAttachmentsUnsupported):
		handler.writeFailure(w, request, webcontract.ErrorInvalidRequest, "This local compute connection only accepts text. Remove files before sending.")
	case errors.Is(err, domain.ErrUploadIntentConflict), errors.Is(err, domain.ErrUploadIntentExpired),
		errors.Is(err, domain.ErrUploadIntentCommitted), errors.Is(err, domain.ErrUploadIntentNotCommitted),
		errors.Is(err, domain.ErrUploadIntentClaimed), errors.Is(err, domain.ErrUploadMismatch):
		handler.writeFailure(w, request, webcontract.ErrorConflict, "The upload state conflicts with this request.")
	case errors.Is(err, domain.ErrMembershipDenied), errors.Is(err, domain.ErrMembershipVersionChanged),
		errors.Is(err, domain.ErrExternalIdentityConflict), errors.Is(err, domain.ErrWebSessionRotation):
		handler.writeFailure(w, request, webcontract.ErrorAccessDenied, "The requested operation is not authorized.")
	case errors.Is(err, domain.ErrLoginChallengeConsumed), errors.Is(err, domain.ErrLoginChallengeExpired),
		errors.Is(err, telegramoidc.ErrProviderResponse):
		handler.writeFailure(w, request, webcontract.ErrorAccessDenied, "The login transaction could not be verified.")
	default:
		var staleBinding domain.StaleBindingError
		if errors.As(err, &staleBinding) {
			handler.writeFailure(w, request, webcontract.ErrorConflict, "The frontend binding has changed.")
			return
		}
		var validation domain.ValidationError
		if errors.As(err, &validation) {
			handler.writeFailure(w, request, webcontract.ErrorInvalidRequest, "The request is invalid.")
			return
		}
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The service is temporarily unavailable.")
	}
}

func (handler *Handler) writeLoginError(
	w http.ResponseWriter,
	request *http.Request,
	reason string,
	err error,
	subject *domain.ExternalSubject,
	userID domain.UserID,
) {
	stage, class := opssignal.AuthStart, opssignal.Unexpected
	switch reason {
	case "challenge_persistence_failed":
		stage, class = opssignal.AuthChallenge, opssignal.Store
	case "provider_authorization_failed":
		stage, class = opssignal.AuthProvider, opssignal.Provider
	}
	handler.observeFailure(request.Context(), opssignal.WebAuthFailure, stage, class, err)
	if auditErr := handler.recordLoginFailure(request, reason, subject, userID); auditErr != nil {
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The service is temporarily unavailable.")
		return
	}
	handler.writeError(w, request, err)
}

// writeCallbackFailure clears the code/state-bearing callback URL with one
// stable same-origin UI redirect. Provider error names, descriptions, token
// failures, and enrollment details remain server-side and are never reflected
// into the browser URL or response body.
func (handler *Handler) writeCallbackFailure(
	w http.ResponseWriter,
	request *http.Request,
	reason string,
	subject *domain.ExternalSubject,
	userID domain.UserID,
) {
	code := webcontract.ErrorAccessDenied
	if err := handler.recordLoginFailure(request, reason, subject, userID); err != nil {
		handler.config.Logger.Error("web login failure audit could not be persisted",
			"request_id", requestIDFrom(request), "reason", reason,
		)
		// The callback URL may contain authorization material, so clear it with
		// the same stable redirect shape while failing the login closed. The UI
		// receives only a public error code; provider and audit details remain
		// server-side.
		code = webcontract.ErrorTemporarilyUnavailable
	}
	location := url.URL{Path: webcontract.RouteLogin}
	query := location.Query()
	query.Set(webcontract.AuthErrorQueryName, string(code))
	location.RawQuery = query.Encode()
	w.Header().Set("Location", location.String())
	w.WriteHeader(http.StatusSeeOther)
}

func (handler *Handler) writeLoginFailure(
	w http.ResponseWriter,
	request *http.Request,
	reason string,
	code webcontract.ErrorCode,
	message string,
	subject *domain.ExternalSubject,
	userID domain.UserID,
) {
	if err := handler.recordLoginFailure(request, reason, subject, userID); err != nil {
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The service is temporarily unavailable.")
		return
	}
	handler.writeFailure(w, request, code, message)
}

func (handler *Handler) recordLoginFailure(
	request *http.Request,
	reason string,
	subject *domain.ExternalSubject,
	userID domain.UserID,
) error {
	event := handler.securityEvent(request, domain.WebSecurityLoginFailed, reason, subject, "", userID, 0)
	err := handler.config.Store.RecordWebSecurityEvent(request.Context(), event)
	handler.observeFailure(request.Context(), opssignal.WebAuthFailure, opssignal.AuthSession, opssignal.Store, err)
	return err
}

func (handler *Handler) securityEvent(
	request *http.Request,
	action domain.WebSecurityAuditAction,
	reason string,
	subject *domain.ExternalSubject,
	tenantID domain.TenantID,
	userID domain.UserID,
	membershipVersion uint64,
) domain.WebSecurityAuditEvent {
	event := domain.WebSecurityAuditEvent{
		RequestID: requestIDFrom(request), Action: action,
		TenantID: tenantID, UserID: userID,
		MembershipSecurityVersion: membershipVersion, ReasonCode: reason,
		OccurredAt: handler.config.Clock.Now().UTC(),
	}
	if subject != nil {
		event.Provider = subject.Provider
		event.SubjectFingerprint = domain.DigestSecret(subject.String())
	}
	if subject == nil {
		event.Provider = loginCallbackProvider(request.URL.Path)
		if event.Provider == "" {
			p, ok := handler.loginConfig(domain.IdentityProvider(request.PathValue("provider")))
			if ok {
				event.Provider = p.Provider
			}
		}
	}
	return event
}

func (handler *Handler) writeFailure(w http.ResponseWriter, request *http.Request, code webcontract.ErrorCode, message string) {
	requestID := w.Header().Get("X-Request-ID")
	handler.writeJSON(w, code.HTTPStatus(), webcontract.ErrorEnvelope{Error: webcontract.Error{
		Code: code, Message: message, RequestID: requestID,
	}})
	_ = request
}

func (handler *Handler) writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (handler *Handler) writeBoundedJSON(
	w http.ResponseWriter,
	request *http.Request,
	value any,
	limit int,
) {
	payload, err := json.Marshal(value)
	if err != nil || len(payload)+1 > limit {
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The response could not be encoded within its public limit.")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(payload, '\n'))
}

func (handler *Handler) writeJSONConditional(
	w http.ResponseWriter,
	request *http.Request,
	value any,
	pollAfter time.Duration,
) {
	payload, err := json.Marshal(value)
	if err != nil {
		handler.writeFailure(w, request, webcontract.ErrorTemporarilyUnavailable, "The response could not be encoded.")
		return
	}
	digest := sha256.Sum256(payload)
	etag := `"sha256-` + base64.RawURLEncoding.EncodeToString(digest[:]) + `"`
	w.Header().Set("ETag", etag)
	if pollAfter > 0 {
		seconds := int64((pollAfter + time.Second - 1) / time.Second)
		w.Header().Set("Retry-After", strconv.FormatInt(seconds, 10))
		w.Header().Set("X-Sessionless-Poll-After-Ms", strconv.FormatInt(pollAfter.Milliseconds(), 10))
	}
	if request.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(payload, '\n'))
}

func decodeJSON(request *http.Request, target any) error {
	payload, err := io.ReadAll(io.LimitReader(request.Body, maxRequestBytes+1))
	if err != nil {
		return domain.ValidationError{Field: "request.body", Reason: "could not be read"}
	}
	if len(payload) > maxRequestBytes {
		return errRequestTooLarge
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return domain.ValidationError{Field: "request.body", Reason: "must contain one valid JSON value with only documented fields"}
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return domain.ValidationError{Field: "request.body", Reason: "must contain exactly one JSON value"}
	}
	return nil
}

func sessionSummary(record ports.SessionRecord) webcontract.SessionSummary {
	summary := webcontract.SessionSummary{
		SessionID: record.Session.ID, Status: record.Session.Status,
		Title: record.Display.Title, Preview: record.Display.Preview,
		FrontendOrigin: record.Display.Origin, LastSeq: record.Session.LastEventSequence,
		CreatedAt: record.Session.CreatedAt, UpdatedAt: record.Session.UpdatedAt,
		ArchivedAt: record.Session.ArchivedAt,
	}
	if record.Run != nil {
		run := projectRun(*record.Run, record.Provider)
		summary.CurrentRun = &run
	}
	return summary
}

func projectRun(run domain.Run, provider string) webcontract.Run {
	return webcontract.Run{
		RunID: run.ID, SessionID: run.SessionID, TriggerID: run.TriggerEventID,
		SubscriptionConnectionID: run.SubscriptionConnectionID, Provider: provider,
		Status: run.Status, CreatedAt: run.CreatedAt, UpdatedAt: run.UpdatedAt, FinishedAt: run.FinishedAt,
	}
}

func projectEvent(item sessionapi.Event) (webcontract.SessionEvent, error) {
	content := webcontract.EventContent{Data: append(json.RawMessage(nil), item.Payload...)}
	switch item.Event.Kind {
	case domain.SessionEventUserMessage:
		var envelope struct {
			Text        string `json:"text"`
			Attachments []struct {
				Name      string         `json:"name"`
				MediaType string         `json:"media_type"`
				Blob      domain.BlobRef `json:"blob"`
			} `json:"attachments"`
		}
		if json.Unmarshal(item.Payload, &envelope) == nil {
			content.Text, content.Data = envelope.Text, nil
			for _, attachment := range envelope.Attachments {
				content.Attachments = append(content.Attachments, webcontract.Attachment{
					Name: attachment.Name, MediaType: attachment.MediaType, Size: attachment.Blob.Size,
				})
			}
		}
	case domain.SessionEventAssistantMessage:
		var tag struct {
			Schema string `json:"schema"`
		}
		// Unmarshal may set a later v2 tag AND return an earlier field-type
		// error. Never treat that ambiguous partial decode as legacy content.
		if json.Unmarshal(item.Payload, &tag) != nil {
			return webcontract.SessionEvent{}, errors.New("invalid canonical assistant material")
		}
		if strings.HasPrefix(tag.Schema, "sessionless.assistant-message.") && tag.Schema != "sessionless.assistant-message.v1" && tag.Schema != domain.CitedAssistantMessageSchemaV2 {
			return webcontract.SessionEvent{}, errors.New("unsupported canonical assistant material")
		}
		if tag.Schema == domain.CitedAssistantMessageSchemaV2 {
			value, err := domain.DecodeCitedAssistantMessageV2(item.Payload, domain.CitedAnswerBytesV1, uint64(len(item.Payload)))
			if err != nil || item.Event.RunID == nil || item.Event.RunID.Validate() != nil || value.Citations.RunID != *item.Event.RunID {
				// An invalid explicit v2 cannot become an ordinary uncited answer
				// or a generic raw-data response. The endpoint emits a safe error.
				return webcontract.SessionEvent{}, errors.New("invalid canonical cited assistant material")
			}
			manifest := value.Citations.Clone()
			content.Text, content.Data, content.Citations = value.Summary, nil, &manifest
			content.ArtifactManifest = &webcontract.AssistantArtifactManifest{RunID: *item.Event.RunID, ManifestID: value.ArtifactManifestID}
			break
		}
		var envelope struct {
			Summary            string                    `json:"summary"`
			ArtifactManifestID domain.ArtifactManifestID `json:"artifact_manifest_id"`
		}
		if json.Unmarshal(item.Payload, &envelope) == nil && envelope.Summary != "" {
			content.Text, content.Data = envelope.Summary, nil
			if item.Event.RunID != nil && envelope.ArtifactManifestID.Validate() == nil {
				content.ArtifactManifest = &webcontract.AssistantArtifactManifest{
					RunID: *item.Event.RunID, ManifestID: envelope.ArtifactManifestID,
				}
			}
		}
	}
	return webcontract.SessionEvent{
		EventID: item.Event.ID, Sequence: item.Event.Sequence, Kind: item.Event.Kind,
		RunID: cloneEventRunID(item.Event.RunID), Content: content, CreatedAt: item.Event.CreatedAt,
	}, nil
}

// Copy only canonical correlation from the already participant-authorized
// event. Do not infer linkage/reasons or perform per-event runtime reads.
func cloneEventRunID(id *domain.RunID) *domain.RunID {
	if id == nil || id.Validate() != nil {
		return nil
	}
	copy := *id
	return &copy
}

func queryLimit(request *http.Request, fallback uint32) uint32 {
	raw := request.URL.Query().Get("limit")
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseUint(raw, 10, 32)
	if err != nil {
		return 0
	}
	return uint32(value)
}

func attachedWorkerListQuery(request *http.Request) (webcontract.AttachedWorkerListQuery, error) {
	values := request.URL.Query()
	for key, entries := range values {
		if key != "after_worker_id" && key != "limit" {
			return webcontract.AttachedWorkerListQuery{}, domain.ValidationError{Field: "attached_workers.query", Reason: "contains an unknown parameter"}
		}
		if len(entries) != 1 || entries[0] == "" {
			return webcontract.AttachedWorkerListQuery{}, domain.ValidationError{Field: "attached_workers." + key, Reason: "must appear once with a value"}
		}
	}
	query := webcontract.AttachedWorkerListQuery{Limit: 20}
	if raw, found := values["after_worker_id"]; found {
		query.AfterWorkerID = domain.AttachedWorkerID(raw[0])
	}
	if raw, found := values["limit"]; found {
		limit, err := strconv.ParseUint(raw[0], 10, 64)
		if err != nil {
			return webcontract.AttachedWorkerListQuery{}, domain.ValidationError{Field: "attached_workers.limit", Reason: "must be an unsigned integer"}
		}
		query.Limit = limit
	}
	if err := query.Validate(); err != nil {
		return webcontract.AttachedWorkerListQuery{}, err
	}
	return query, nil
}

func optionalUint64(request *http.Request, name string) (*uint64, error) {
	raw, exists := request.URL.Query()[name]
	if !exists {
		return nil, nil
	}
	if len(raw) != 1 || raw[0] == "" {
		return nil, domain.ValidationError{Field: name, Reason: "must be one unsigned integer"}
	}
	value, err := strconv.ParseUint(raw[0], 10, 64)
	if err != nil {
		return nil, domain.ValidationError{Field: name, Reason: "must be one unsigned integer"}
	}
	return &value, nil
}

func pollAfterRun(run *webcontract.Run) time.Duration {
	if run != nil && !run.Status.Terminal() {
		return 2 * time.Second
	}
	return 0
}

func pollAfterRuns(runs []webcontract.Run) time.Duration {
	for index := range runs {
		if delay := pollAfterRun(&runs[index]); delay > 0 {
			return delay
		}
	}
	return 0
}

func pollAfterSessions(sessions []webcontract.SessionSummary) time.Duration {
	for index := range sessions {
		if delay := pollAfterRun(sessions[index].CurrentRun); delay > 0 {
			return delay
		}
	}
	return 0
}

func loginBindingCookie(value string, ttl time.Duration) *http.Cookie {
	return &http.Cookie{
		Name: LoginBindingCookieName, Value: value, Path: "/", MaxAge: int(ttl.Seconds()),
		Secure: true, HttpOnly: true, SameSite: http.SameSiteLaxMode,
	}
}

func clearCookie(name string, httpOnly bool) *http.Cookie {
	return &http.Cookie{
		Name: name, Value: "", Path: "/", MaxAge: -1,
		Secure: true, HttpOnly: httpOnly, SameSite: http.SameSiteLaxMode,
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (recorder *statusRecorder) Unwrap() http.ResponseWriter { return recorder.ResponseWriter }

func (recorder *statusRecorder) WriteHeader(status int) {
	recorder.status = status
	recorder.ResponseWriter.WriteHeader(status)
}

var errCSRF = errors.New("web mutation CSRF validation failed")
var errRequestTooLarge = errors.New("web request body exceeds the configured limit")

type requestIDKey struct{}

func requestIDFrom(request *http.Request) string {
	requestID, _ := request.Context().Value(requestIDKey{}).(string)
	return requestID
}

var _ http.Handler = (*Handler)(nil)
