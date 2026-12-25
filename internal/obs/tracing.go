package obs

import (
	"context"
	"os"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Tracer is the harness tracer. Without SetupTracing it is a no-op.
func Tracer() trace.Tracer { return otel.Tracer("go-sre-harness") }

// SetupTracing installs an OTLP/HTTP exporter when OTEL_EXPORTER_OTLP_ENDPOINT
// (or ..._TRACES_ENDPOINT) is set; the exporter reads the standard OTEL_* env.
// Prompts and tool outputs are never span attributes, only refs and hashes.
func SetupTracing(ctx context.Context, service string) (func(context.Context) error, bool, error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, false, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, false, err
	}
	res, _ := resource.Merge(resource.Default(), resource.NewSchemaless(attribute.String("service.name", service)))
	ratio := traceSampleRatio(os.Getenv)
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	return tp.Shutdown, true, nil
}

// traceSampleRatio reads OTEL_TRACES_SAMPLER_ARG or HARNESS_TRACE_SAMPLE_RATIO
// in [0, 1], defaulting to 1.0 when unset or invalid.
func traceSampleRatio(getenv func(string) string) float64 {
	for _, key := range []string{"OTEL_TRACES_SAMPLER_ARG", "HARNESS_TRACE_SAMPLE_RATIO"} {
		raw := strings.TrimSpace(getenv(key))
		if raw == "" {
			continue
		}
		v, err := strconv.ParseFloat(raw, 64)
		if err != nil || !(v >= 0 && v <= 1) {
			continue
		}
		return v
	}
	return 1.0
}

// TraceID returns the current trace ID (for audit rows), or "".
func TraceID(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}
