package domain

import (
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

type DispatchStatus string

const (
	DispatchPending   DispatchStatus = "pending"
	DispatchPublished DispatchStatus = "published"
	DispatchCancelled DispatchStatus = "cancelled"
)

func (status DispatchStatus) Valid() bool {
	return status == DispatchPending || status == DispatchPublished || status == DispatchCancelled
}

func CanTransitionDispatch(from, to DispatchStatus) bool {
	return from == DispatchPending && (to == DispatchPublished || to == DispatchCancelled)
}

type DispatchOutbox struct {
	ID                         DispatchOutboxID              `json:"id"`
	TenantID                   TenantID                      `json:"tenant_id"`
	RunID                      RunID                         `json:"run_id"`
	AttemptID                  AttemptID                     `json:"attempt_id"`
	InputManifestID            ArtifactManifestID            `json:"input_manifest_id"`
	ContextSnapshot            BlobRef                       `json:"context_snapshot"`
	ContextWindow              *SessionContextWindow         `json:"context_window,omitempty"`
	WorkspaceSnapshot          *BlobRef                      `json:"workspace_snapshot,omitempty"`
	SkillBundle                *BlobRef                      `json:"skill_bundle,omitempty"`
	AllowedMCPServers          []string                      `json:"allowed_mcp_servers,omitempty"`
	CredentialOwnerUserID      UserID                        `json:"credential_owner_user_id,omitempty"`
	ExecutionPlacementV2       ExecutionPlacementV2          `json:"execution_placement"`
	HarnessBinding             HarnessBindingV2              `json:"harness_binding"`
	SubstrateBinding           *SubstrateBindingV1           `json:"substrate_binding,omitempty"`
	AdmissionCostCeiling       *AdmissionCostCeilingV2       `json:"admission_cost_ceiling,omitempty"`
	LocalCapacityAssociation   *LocalCapacityAssociationV1   `json:"local_capacity_association,omitempty"`
	ManagedCapacityAssociation *ManagedCapacityAssociationV1 `json:"managed_capacity_association,omitempty"`
	// Strict producer bytes preserve exact integers inside this JSON projection.
	// Original intent is not final admission or source authentication.
	OwnedExecutionSourceRecord string               `json:"owned_execution_source_record,omitempty"`
	Origin                     *FrontendEventOrigin `json:"origin,omitempty"`
	// DeliveryChat and ReplyToMessageID are the compatibility bridge for the
	// pre-canonical Telegram worker flow. New ingress paths use Origin; #37
	// removes this bridge when Telegram projects canonical assistant events.
	DeliveryChat     TelegramChatRef `json:"delivery_chat"`
	ReplyToMessageID int64           `json:"reply_to_message_id"`
	Status           DispatchStatus  `json:"status"`
	IdempotencyKey   IdempotencyKey  `json:"idempotency_key"`
	CreatedAt        time.Time       `json:"created_at"`
	UpdatedAt        time.Time       `json:"updated_at"`
}

func (outbox DispatchOutbox) Clone() DispatchOutbox {
	outbox.ManagedCapacityAssociation = cloneManagedCapacity(outbox.ManagedCapacityAssociation)
	if outbox.LocalCapacityAssociation != nil {
		value := *outbox.LocalCapacityAssociation
		outbox.LocalCapacityAssociation = &value
	}
	if outbox.ContextWindow != nil {
		value := *outbox.ContextWindow
		if value.SnapshotVersion != nil {
			version := *value.SnapshotVersion
			value.SnapshotVersion = &version
		}
		outbox.ContextWindow = &value
	}
	for _, ref := range []**BlobRef{&outbox.WorkspaceSnapshot, &outbox.SkillBundle} {
		if *ref != nil {
			value := **ref
			*ref = &value
		}
	}
	outbox.AllowedMCPServers = slices.Clone(outbox.AllowedMCPServers)
	outbox.HarnessBinding = outbox.HarnessBinding.Clone()
	if outbox.SubstrateBinding != nil {
		value := *outbox.SubstrateBinding
		outbox.SubstrateBinding = &value
	}
	if outbox.AdmissionCostCeiling != nil {
		value := outbox.AdmissionCostCeiling.Clone()
		outbox.AdmissionCostCeiling = &value
	}
	if outbox.Origin != nil {
		value := *outbox.Origin
		outbox.Origin = &value
	}
	return outbox
}

func (outbox DispatchOutbox) ValidateForAttempt(run Run, attempt Attempt) error {
	if err := attempt.ValidateForRun(run); err != nil {
		return err
	}
	if err := outbox.ID.Validate(); err != nil {
		return err
	}
	if err := EnsureSameTenant(run.TenantID, outbox.TenantID); err != nil {
		return err
	}
	if outbox.RunID != run.ID || outbox.AttemptID != attempt.ID {
		return ValidationError{Field: "dispatch_outbox", Reason: "must reference the owning run and attempt"}
	}
	if err := outbox.InputManifestID.Validate(); err != nil {
		return err
	}
	if outbox.ContextWindow != nil {
		if err := outbox.ContextWindow.Validate(); err != nil {
			return err
		}
	} else {
		if err := validateWorkerBlob(run.TenantID, "dispatch_outbox.context_snapshot", outbox.ContextSnapshot); err != nil {
			return err
		}
	}
	if outbox.WorkspaceSnapshot != nil {
		if err := validateWorkerBlob(run.TenantID, "dispatch_outbox.workspace_snapshot", *outbox.WorkspaceSnapshot); err != nil {
			return err
		}
	}
	if outbox.SkillBundle != nil {
		if err := validateWorkerBlob(run.TenantID, "dispatch_outbox.skill_bundle", *outbox.SkillBundle); err != nil {
			return err
		}
	}
	if outbox.CredentialOwnerUserID != "" {
		if err := outbox.CredentialOwnerUserID.Validate(); err != nil {
			return err
		}
	}
	if err := outbox.ExecutionPlacementV2.Validate(); err != nil {
		return err
	}
	if err := ValidateExecutionAuthorityProjection(outbox.ExecutionPlacementV2, outbox.SubstrateBinding, outbox.AdmissionCostCeiling); err != nil {
		return err
	}
	if err := outbox.HarnessBinding.ValidateForScope(
		outbox.TenantID, outbox.CredentialOwnerUserID, outbox.RunID, outbox.AttemptID, outbox.ExecutionPlacementV2,
	); err != nil {
		return err
	}
	if err := outbox.HarnessBinding.ValidateAdmissionCostCeiling(outbox.AdmissionCostCeiling); err != nil {
		return err
	}
	if err := validateExecutionCapacityProjection(run, outbox.LocalCapacityAssociation, outbox.ManagedCapacityAssociation, outbox.OwnedExecutionSourceRecord,
		AttemptExecutionSourceScopeV1{TenantID: outbox.TenantID, SessionID: run.SessionID, OwnerUserID: outbox.CredentialOwnerUserID, RunID: outbox.RunID, AttemptID: outbox.AttemptID},
		outbox.ExecutionPlacementV2, outbox.HarnessBinding, outbox.SubstrateBinding, outbox.AdmissionCostCeiling); err != nil {
		return err
	}
	if outbox.Origin == nil && outbox.DeliveryChat.ChatID == 0 {
		return ValidationError{Field: "dispatch_outbox.origin", Reason: "a frontend origin or legacy delivery target is required"}
	}
	if outbox.Origin != nil {
		if err := outbox.Origin.Validate(); err != nil {
			return err
		}
	}
	if outbox.DeliveryChat.ChatID != 0 {
		if err := outbox.DeliveryChat.Validate(); err != nil {
			return err
		}
		if err := EnsureSameTenant(run.TenantID, outbox.DeliveryChat.TenantID); err != nil {
			return err
		}
		if outbox.ReplyToMessageID == 0 {
			return ValidationError{Field: "dispatch_outbox.reply_to_message_id", Reason: "must not be zero for a legacy delivery target"}
		}
	}
	if !outbox.Status.Valid() {
		return ValidationError{Field: "dispatch_outbox.status", Reason: "is unknown"}
	}
	if err := outbox.IdempotencyKey.Validate(); err != nil {
		return err
	}
	if outbox.CreatedAt.IsZero() || outbox.UpdatedAt.Before(outbox.CreatedAt) {
		return ValidationError{Field: "dispatch_outbox.updated_at", Reason: "must not be before a non-zero created_at"}
	}
	return nil
}

func (outbox *DispatchOutbox) Transition(to DispatchStatus, at time.Time) error {
	if outbox == nil {
		return ValidationError{Field: "dispatch_outbox", Reason: "must not be nil"}
	}
	if !CanTransitionDispatch(outbox.Status, to) {
		return ValidationError{Field: "dispatch_outbox.status", Reason: "transition is not allowed"}
	}
	if at.Before(outbox.UpdatedAt) {
		return ValidationError{Field: "dispatch_outbox.updated_at", Reason: "transition time must not move backwards"}
	}
	outbox.Status = to
	outbox.UpdatedAt = at
	return nil
}

type DeliveryStatus string

const (
	DeliveryPending   DeliveryStatus = "pending"
	DeliverySending   DeliveryStatus = "sending"
	DeliveryRetryWait DeliveryStatus = "retry_wait"
	DeliverySent      DeliveryStatus = "sent"
	DeliveryFailed    DeliveryStatus = "failed"
	DeliveryCancelled DeliveryStatus = "cancelled"
)

func (status DeliveryStatus) Valid() bool {
	switch status {
	case DeliveryPending, DeliverySending, DeliveryRetryWait, DeliverySent, DeliveryFailed, DeliveryCancelled:
		return true
	default:
		return false
	}
}

func (status DeliveryStatus) Terminal() bool {
	return status == DeliverySent || status == DeliveryFailed || status == DeliveryCancelled
}

func CanTransitionDelivery(from, to DeliveryStatus) bool {
	switch from {
	case DeliveryPending:
		return to == DeliverySending || to == DeliveryCancelled
	case DeliverySending:
		return to == DeliverySent || to == DeliveryRetryWait || to == DeliveryFailed || to == DeliveryCancelled
	case DeliveryRetryWait:
		return to == DeliverySending || to == DeliveryFailed || to == DeliveryCancelled
	default:
		return false
	}
}

type TelegramDeliveryOutbox struct {
	ID                 TelegramDeliveryID     `json:"id"`
	TenantID           TenantID               `json:"tenant_id"`
	RunID              RunID                  `json:"run_id"`
	Chat               TelegramChatRef        `json:"chat"`
	ReplyToMessageID   int64                  `json:"reply_to_message_id"`
	Payload            BlobRef                `json:"payload"`
	Text               string                 `json:"text,omitempty"`
	ArtifactManifestID *ArtifactManifestID    `json:"artifact_manifest_id,omitempty"`
	Projection         *TelegramProjectionRef `json:"projection,omitempty"`
	Status             DeliveryStatus         `json:"status"`
	IdempotencyKey     IdempotencyKey         `json:"idempotency_key"`
	AttemptCount       uint32                 `json:"attempt_count"`
	NextAttemptAt      *time.Time             `json:"next_attempt_at,omitempty"`
	CreatedAt          time.Time              `json:"created_at"`
	UpdatedAt          time.Time              `json:"updated_at"`
}

func (delivery TelegramDeliveryOutbox) ValidateForRun(run Run) error {
	if err := run.Validate(); err != nil {
		return err
	}
	if err := delivery.ID.Validate(); err != nil {
		return err
	}
	if err := EnsureSameTenant(run.TenantID, delivery.TenantID); err != nil {
		return err
	}
	if delivery.RunID != run.ID {
		return ValidationError{Field: "telegram_delivery.run_id", Reason: "must reference the owning run"}
	}
	if err := delivery.Chat.Validate(); err != nil {
		return err
	}
	if err := EnsureSameTenant(run.TenantID, delivery.Chat.TenantID); err != nil {
		return err
	}
	if delivery.ReplyToMessageID < 0 || (delivery.ReplyToMessageID == 0 && delivery.Projection == nil) {
		return ValidationError{Field: "telegram_delivery.reply_to_message_id", Reason: "must be positive for legacy delivery and non-negative for a projection"}
	}
	if delivery.Projection != nil {
		if err := delivery.Projection.Validate(); err != nil {
			return err
		}
		if delivery.Projection.SessionID != run.SessionID || delivery.Projection.TriggerEventID != run.TriggerEventID {
			return ValidationError{Field: "telegram_delivery.projection", Reason: "must reference the owning run session and trigger event"}
		}
	}
	hasText := strings.TrimSpace(delivery.Text) != ""
	hasPayload := delivery.Payload.Key != ""
	if hasText == hasPayload {
		return ValidationError{
			Field:  "telegram_delivery.content",
			Reason: "must contain exactly one of inline text or a blob payload",
		}
	}
	if hasText {
		if utf8.RuneCountInString(delivery.Text) > 4096 {
			return ValidationError{
				Field:  "telegram_delivery.text",
				Reason: "must not exceed 4096 Unicode characters",
			}
		}
	} else {
		if err := delivery.Payload.Validate(); err != nil {
			return err
		}
		if err := EnsureSameTenant(run.TenantID, delivery.Payload.TenantID); err != nil {
			return err
		}
	}
	if delivery.ArtifactManifestID != nil {
		if err := delivery.ArtifactManifestID.Validate(); err != nil {
			return err
		}
	}
	if !delivery.Status.Valid() {
		return ValidationError{Field: "telegram_delivery.status", Reason: "is unknown"}
	}
	if err := delivery.IdempotencyKey.Validate(); err != nil {
		return err
	}
	if delivery.Status == DeliveryRetryWait && delivery.NextAttemptAt == nil {
		return ValidationError{Field: "telegram_delivery.next_attempt_at", Reason: "is required while waiting to retry"}
	}
	if delivery.Status != DeliveryRetryWait && delivery.NextAttemptAt != nil {
		return ValidationError{Field: "telegram_delivery.next_attempt_at", Reason: "is allowed only while waiting to retry"}
	}
	if delivery.CreatedAt.IsZero() || delivery.UpdatedAt.Before(delivery.CreatedAt) {
		return ValidationError{Field: "telegram_delivery.updated_at", Reason: "must not be before a non-zero created_at"}
	}
	return nil
}

func (delivery *TelegramDeliveryOutbox) Transition(to DeliveryStatus, at time.Time, retryAt *time.Time) error {
	if delivery == nil {
		return ValidationError{Field: "telegram_delivery", Reason: "must not be nil"}
	}
	if !CanTransitionDelivery(delivery.Status, to) {
		return ValidationError{Field: "telegram_delivery.status", Reason: "transition is not allowed"}
	}
	if at.Before(delivery.UpdatedAt) {
		return ValidationError{Field: "telegram_delivery.updated_at", Reason: "transition time must not move backwards"}
	}
	if to == DeliveryRetryWait {
		if retryAt == nil || !retryAt.After(at) {
			return ValidationError{Field: "telegram_delivery.next_attempt_at", Reason: "must be after the transition time"}
		}
		delivery.NextAttemptAt = retryAt
	} else {
		delivery.NextAttemptAt = nil
	}
	if to == DeliverySending {
		delivery.AttemptCount++
	}
	delivery.Status = to
	delivery.UpdatedAt = at
	return nil
}
