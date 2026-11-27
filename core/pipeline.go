package core

import (
	"github.com/kannon007/AirMQ/pkg/pipeline"
)

// Idiomatic Go pipeline type aliases.

// Message is a pooled message envelope passed through a Pipe.
type Message = pipeline.Message

// Context carries the active Message, cancellation, and per-message attributes across processors.
type Context = pipeline.Context

// Processor defines the self-contained Match/Process contract for pipeline middleware.
type Processor = pipeline.Processor

// ProcessorStats holds runtime invocation, drop, and latency metrics for a Processor.
type ProcessorStats = pipeline.ProcessorStats

// Pipe is an ordered chain of self-contained Processors.
type Pipe = pipeline.Pipe

// Pipeline is an alias for Pipe.
type Pipeline = pipeline.Pipe

// Router dispatches topics to bound Pipes with an atomic fast-path bypass.
type Router = pipeline.Router

// Validator validates message payloads against a specific format or schema.
type Validator = pipeline.Validator

// AuthProcessor is a built-in Processor that enforces client/username authorization.
type AuthProcessor = pipeline.AuthProcessor

// ValidateProcessor is a built-in Processor that validates payloads with a Validator.
type ValidateProcessor = pipeline.ValidateProcessor

// ForwardProcessor is a built-in Processor that forwards messages to an external sink.
type ForwardProcessor = pipeline.ForwardProcessor

// TransformProcessor is a built-in Processor that mutates or enriches messages.
type TransformProcessor = pipeline.TransformProcessor

// FilterProcessor is a built-in Processor that filters messages using a predicate.
type FilterProcessor = pipeline.FilterProcessor

// FuncProcessor adapts Match and Process closures into a Processor.
type FuncProcessor = pipeline.FuncProcessor

// Pipeline error variables.
var (
	// ErrMessageDropped indicates the message was intentionally dropped by a processor.
	ErrMessageDropped = pipeline.ErrMessageDropped
	// ErrAborted indicates pipeline execution was aborted by an explicit error.
	ErrAborted = pipeline.ErrAborted
	// ErrUnauthorized indicates the message failed an authorization processor check.
	ErrUnauthorized = pipeline.ErrUnauthorized
	// ErrProcessorPanicked indicates a processor panicked during execution and was recovered.
	ErrProcessorPanicked = pipeline.ErrProcessorPanicked
)

// Pipeline, processor, validator, and pool constructors.
var (
	// NewPipe creates a new empty processor Pipe.
	NewPipe = pipeline.NewPipe
	// NewPipeline is an alias for NewPipe.
	NewPipeline = pipeline.NewPipe
	// NewRouter creates an empty topic-to-Pipe Router.
	NewRouter = pipeline.NewRouter
	// NewFuncProcessor constructs a Processor from match and process functions.
	NewFuncProcessor = pipeline.NewFuncProcessor

	// NewAuthProcessor creates an AuthProcessor.
	NewAuthProcessor = pipeline.NewAuthProcessor
	// NewValidateProcessor creates a ValidateProcessor wrapping a Validator.
	NewValidateProcessor = pipeline.NewValidateProcessor
	// NewForwardProcessor creates a ForwardProcessor.
	NewForwardProcessor = pipeline.NewForwardProcessor
	// NewTransformProcessor creates a TransformProcessor.
	NewTransformProcessor = pipeline.NewTransformProcessor
	// NewFilterProcessor creates a FilterProcessor.
	NewFilterProcessor = pipeline.NewFilterProcessor

	// WithAuthTopic restricts an AuthProcessor to a topic filter.
	WithAuthTopic = pipeline.WithAuthTopic
	// WithAuthMatch sets a custom Match predicate on an AuthProcessor.
	WithAuthMatch = pipeline.WithAuthMatch
	// WithValidateTopic restricts a ValidateProcessor to a topic filter.
	WithValidateTopic = pipeline.WithValidateTopic
	// WithValidateOnFail sets a failure callback on a ValidateProcessor.
	WithValidateOnFail = pipeline.WithValidateOnFail
	// WithValidateMatch sets a custom Match predicate on a ValidateProcessor.
	WithValidateMatch = pipeline.WithValidateMatch
	// WithForwardTopic restricts a ForwardProcessor to a topic filter.
	WithForwardTopic = pipeline.WithForwardTopic
	// WithForwardMatch sets a custom Match predicate on a ForwardProcessor.
	WithForwardMatch = pipeline.WithForwardMatch
	// WithTransformTopic restricts a TransformProcessor to a topic filter.
	WithTransformTopic = pipeline.WithTransformTopic
	// WithTransformMatch sets a custom Match predicate on a TransformProcessor.
	WithTransformMatch = pipeline.WithTransformMatch

	// NewRawValidator creates a byte-length boundary Validator.
	NewRawValidator = pipeline.NewRawValidator
	// NewBinaryValidator creates a binary/TLV/Protobuf payload Validator.
	NewBinaryValidator = pipeline.NewBinaryValidator
	// NewJSONValidator creates a zero-alloc JSON syntax Validator.
	NewJSONValidator = pipeline.NewJSONValidator

	// WithMagic configures a required header magic byte prefix on BinaryValidator.
	WithMagic = pipeline.WithMagic
	// WithTLVValidation enables TLV frame consistency checks on BinaryValidator.
	WithTLVValidation = pipeline.WithTLVValidation
	// WithProtobufFormat marks a BinaryValidator as validating Protobuf payloads.
	WithProtobufFormat = pipeline.WithProtobufFormat

	// AcquireMessage obtains a pooled Message envelope from the zero-allocation pool.
	AcquireMessage = pipeline.AcquireMessage
	// ReleaseMessage resets and returns a Message envelope to the pool.
	ReleaseMessage = pipeline.ReleaseMessage
)
