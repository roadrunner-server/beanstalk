package beanstalkjobs

import (
	"bufio"
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/beanstalkd/go-beanstalk"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
	jprop "go.opentelemetry.io/contrib/propagators/jaeger"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

type fakeQueue struct {
	items chan jobs.Job
}

func (q *fakeQueue) Insert(item jobs.Job) { q.items <- item }
func (*fakeQueue) Remove(string) []jobs.Job {
	return nil
}
func (q *fakeQueue) ExtractMin() jobs.Job { return <-q.items }
func (q *fakeQueue) Len() uint64          { return uint64(len(q.items)) }

type fakeBeanstalkJob struct {
	id   uint64
	body []byte
}

type fakeBeanstalkBroker struct {
	mu          sync.Mutex
	putBodies   [][]byte
	jobs        chan fakeBeanstalkJob
	stopReserve chan struct{}
	stopOnce    sync.Once
	nextID      uint64
}

func newFakeBeanstalkBroker(t *testing.T) (*fakeBeanstalkBroker, *ConnPool) {
	t.Helper()

	putClient, putServer := net.Pipe()
	resClient, resServer := net.Pipe()

	broker := &fakeBeanstalkBroker{
		jobs:        make(chan fakeBeanstalkJob, 8),
		stopReserve: make(chan struct{}),
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		broker.servePut(putServer)
	})
	wg.Go(func() {
		broker.serveReserve(resServer)
	})

	t.Cleanup(func() {
		broker.closeReserve()
		_ = putClient.Close()
		_ = putServer.Close()
		_ = resClient.Close()
		_ = resServer.Close()
		wg.Wait()
	})

	connT := beanstalk.NewConn(putClient)
	connTS := beanstalk.NewConn(resClient)

	cp := &ConnPool{
		log:   slog.New(slog.DiscardHandler),
		tName: "default",
		tout:  5 * time.Second,
	}
	cp.connT.Store(connT)
	cp.connTS.Store(connTS)
	cp.t.Store(beanstalk.NewTube(connT, "default"))
	cp.ts.Store(beanstalk.NewTubeSet(connTS, "default"))

	return broker, cp
}

func (b *fakeBeanstalkBroker) closeReserve() {
	b.stopOnce.Do(func() { close(b.stopReserve) })
}

func (b *fakeBeanstalkBroker) servePut(conn net.Conn) {
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fields := strings.Fields(strings.TrimSuffix(line, "\r\n"))
		if len(fields) == 0 {
			return
		}

		switch fields[0] {
		case "use":
			if _, err := fmt.Fprintf(conn, "USING %s\r\n", fields[1]); err != nil {
				return
			}
		case "put":
			size, err := strconv.Atoi(fields[4])
			if err != nil {
				return
			}
			buf := make([]byte, size+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return
			}
			body := bytes.Clone(buf[:size])
			b.mu.Lock()
			b.nextID++
			id := b.nextID
			b.putBodies = append(b.putBodies, body)
			b.mu.Unlock()

			b.jobs <- fakeBeanstalkJob{id: id, body: body}
			if _, err := fmt.Fprintf(conn, "INSERTED %d\r\n", id); err != nil {
				return
			}
		default:
			return
		}
	}
}

func (b *fakeBeanstalkBroker) serveReserve(conn net.Conn) {
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fields := strings.Fields(strings.TrimSuffix(line, "\r\n"))
		if len(fields) == 0 {
			return
		}

		switch fields[0] {
		case "watch":
			if _, err := fmt.Fprintf(conn, "WATCHING 1\r\n"); err != nil {
				return
			}
		case "ignore":
			if _, err := fmt.Fprintf(conn, "WATCHING 1\r\n"); err != nil {
				return
			}
		case "delete":
			if _, err := fmt.Fprintf(conn, "DELETED\r\n"); err != nil {
				return
			}
		case "reserve-with-timeout":
			select {
			case job := <-b.jobs:
				if _, err := fmt.Fprintf(conn, "RESERVED %d %d\r\n", job.id, len(job.body)); err != nil {
					return
				}
				if _, err := conn.Write(job.body); err != nil {
					return
				}
				if _, err := conn.Write([]byte("\r\n")); err != nil {
					return
				}
			case <-b.stopReserve:
				_, _ = fmt.Fprint(conn, "TIMED_OUT\r\n")
				return
			}
		default:
			return
		}
	}
}

func (b *fakeBeanstalkBroker) capturedBodies() [][]byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.putBodies)
}

func newTraceTestDriver(t *testing.T, tp trace.TracerProvider) (*Driver, *fakeBeanstalkBroker, *fakeQueue) {
	t.Helper()

	broker, cp := newFakeBeanstalkBroker(t)
	q := &fakeQueue{items: make(chan jobs.Job, 4)}

	drv := &Driver{
		log:            slog.New(slog.DiscardHandler),
		pq:             q,
		tracer:         tp,
		prop:           propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}, jprop.Jaeger{}),
		pool:           cp,
		reserveTimeout: time.Second,
		tout:           5 * time.Second,
		tName:          "default",
		tubePriority:   new(uint32(0)),
		priority:       10,
		stopCh:         make(chan struct{}, 2),
	}

	var pipe jobs.Pipeline = &testPipeline{name: "mail", driver: pluginName, priority: 10}
	drv.pipeline.Store(&pipe)

	return drv, broker, q
}

func consumeSingleMessage(t *testing.T, drv *Driver, broker *fakeBeanstalkBroker, q *fakeQueue) jobs.Job {
	t.Helper()

	done := make(chan struct{})
	go func() {
		defer close(done)
		drv.listen(t.Context())
	}()

	var item jobs.Job
	select {
	case item = <-q.items:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for listener item")
	}

	drv.stopCh <- struct{}{}
	broker.closeReserve()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for beanstalk listener stop")
	}

	return item
}

func decodeGobHeaders(t *testing.T, raw []byte) map[string][]string {
	t.Helper()
	var item Item
	require.NoError(t, gob.NewDecoder(bytes.NewReader(raw)).Decode(&item))
	return item.Hdrs
}

func TestTracePropagationPushAndConsumeActiveOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	tests := []struct {
		name             string
		inputHeaders     map[string][]string
		extraWantHeaders map[string][]string
		hasParentTrace   bool
		startParentSpan  bool
	}{
		{
			name: "lowercase traceparent, tracestate, and baggage",
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
				"x-custom":    {"keep"},
			},
			extraWantHeaders: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
				"x-custom":   {"keep"},
			},
			hasParentTrace:  true,
			startParentSpan: true,
		},
		{
			name: "canonical Traceparent",
			inputHeaders: map[string][]string{
				"Traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
			},
			hasParentTrace:  true,
			startParentSpan: true,
		},
		{
			name:            "nil headers on Push",
			inputHeaders:    nil,
			startParentSpan: true,
		},
		{
			name:            "background context uses driver tracer on Push",
			inputHeaders:    nil,
			startParentSpan: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, broker, q := newTraceTestDriver(t, tp)

			pushCtx := t.Context()
			if tc.hasParentTrace {
				pushCtx = drv.prop.Extract(pushCtx, headerCarrier(tc.inputHeaders))
			}
			if tc.startParentSpan {
				var sp trace.Span
				pushCtx, sp = tp.Tracer("jobs").Start(pushCtx, "push")
				sp.End()
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(pushCtx, msgJob))

			bodies := broker.capturedBodies()
			require.Len(t, bodies, 1)
			wireHeaders := decodeGobHeaders(t, bodies[0])

			var pushSpan, bsPushSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				switch s.Name {
				case "push":
					pushSpan = s
				case "beanstalk_push":
					bsPushSpan = s
				}
			}
			require.Equal(t, "beanstalk_push", bsPushSpan.Name)
			if tc.startParentSpan {
				require.Equal(t, pushSpan.SpanContext.TraceID(), bsPushSpan.SpanContext.TraceID())
				require.Equal(t, pushSpan.SpanContext.SpanID(), bsPushSpan.Parent.SpanID())
			}
			if tc.hasParentTrace {
				require.Equal(t, incomingTraceID, bsPushSpan.SpanContext.TraceID().String())
			}

			expectedWire := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", bsPushSpan.SpanContext.TraceID().String(), bsPushSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", bsPushSpan.SpanContext.TraceID().String(), bsPushSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedWire, tc.extraWantHeaders)
			require.Equal(t, expectedWire, wireHeaders)

			item := consumeSingleMessage(t, drv, broker, q)

			var bsListenerSpan tracetest.SpanStub
			for _, s := range exp.GetSpans() {
				if s.Name == "beanstalk_listener" {
					bsListenerSpan = s
				}
			}
			require.Equal(t, "beanstalk_listener", bsListenerSpan.Name)
			require.Equal(t, bsPushSpan.SpanContext.TraceID(), bsListenerSpan.SpanContext.TraceID())
			require.Equal(t, bsPushSpan.SpanContext.SpanID(), bsListenerSpan.Parent.SpanID())

			expectedConsumed := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", bsListenerSpan.SpanContext.TraceID().String(), bsListenerSpan.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", bsListenerSpan.SpanContext.TraceID().String(), bsListenerSpan.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expectedConsumed, tc.extraWantHeaders)
			require.Equal(t, expectedConsumed, item.Headers())

			ctxJSON, err := item.Context()
			require.NoError(t, err)

			var parsed struct {
				Headers map[string][]string `json:"headers"`
			}
			require.NoError(t, json.Unmarshal(ctxJSON, &parsed))
			require.Equal(t, expectedConsumed, parsed.Headers)
		})
	}
}

func TestTracePropagationDirectMessageActiveOTEL(t *testing.T) {
	const (
		traceID             = "120f8a404939b97f421a85987290fcd2"
		staleProducerSpanID = "54c68ba15d8bc32d"
		externalSpanID      = "ad7acdb5412c20d6"
	)

	tests := []struct {
		name             string
		headers          map[string][]string
		wantParentSpanID string
		extraWant        map[string][]string
	}{
		{
			name: "external lowercase traceparent with tracestate and baggage",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
				"tracestate":  {"vendor=value"},
				"baggage":     {"user=alice"},
			},
			wantParentSpanID: externalSpanID,
			extraWant: map[string][]string{
				"tracestate": {"vendor=value"},
				"baggage":    {"user=alice"},
			},
		},
		{
			name: "rolling upgrade message with stale lowercase and newer canonical Traceparent",
			headers: map[string][]string{
				"traceparent": {"00-" + traceID + "-" + staleProducerSpanID + "-01"},
				"Traceparent": {"00-" + traceID + "-" + externalSpanID + "-01"},
			},
			wantParentSpanID: externalSpanID,
		},
		{
			name:    "nil message headers start root span without panicking",
			headers: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			exp := tracetest.NewInMemoryExporter()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
			t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

			drv, broker, q := newTraceTestDriver(t, tp)

			var buf bytes.Buffer
			require.NoError(t, gob.NewEncoder(&buf).Encode(&Item{
				Job:     "mail.login",
				Ident:   "job-1",
				Payload: []byte(`{"ok":true}`),
				Hdrs:    maps.Clone(tc.headers),
				Options: &Options{Priority: 1, Pipeline: "mail"},
			}))

			broker.jobs <- fakeBeanstalkJob{id: 1, body: buf.Bytes()}
			item := consumeSingleMessage(t, drv, broker, q)

			spans := exp.GetSpans()
			require.Len(t, spans, 1)
			sp := spans[0]
			require.Equal(t, "beanstalk_listener", sp.Name)

			if tc.wantParentSpanID != "" {
				require.Equal(t, traceID, sp.SpanContext.TraceID().String())
				require.Equal(t, tc.wantParentSpanID, sp.Parent.SpanID().String())
			} else {
				require.False(t, sp.Parent.IsValid())
			}

			expected := map[string][]string{
				"traceparent": {
					fmt.Sprintf("00-%s-%s-01", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
				"uber-trace-id": {
					fmt.Sprintf("%s:%s:0:1", sp.SpanContext.TraceID().String(), sp.SpanContext.SpanID().String()),
				},
			}
			maps.Copy(expected, tc.extraWant)
			require.Equal(t, expected, item.Headers())
		})
	}
}

func TestTracePropagationNonRecordingOTEL(t *testing.T) {
	const (
		incomingTraceID = "120f8a404939b97f421a85987290fcd2"
		producerSpanID  = "54c68ba15d8bc32d"
	)

	neverTP := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.NeverSample()))
	t.Cleanup(func() { _ = neverTP.Shutdown(context.Background()) })

	tests := []struct {
		name                string
		tracer              trace.TracerProvider
		inputHeaders        map[string][]string
		hasParentTrace      bool
		wantWireHeaders     map[string][]string
		wantConsumedHeaders map[string][]string
	}{
		{
			name:   "noop tracer preserves lowercase traceparent without adding canonical or jaeger headers",
			tracer: noop.NewTracerProvider(),
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
		{
			name:            "noop tracer adds no trace headers to empty headers",
			tracer:          noop.NewTracerProvider(),
			inputHeaders:    nil,
			wantWireHeaders: nil,
		},
		{
			name:   "never-sampled SDK tracer preserves lowercase traceparent without injecting unrecorded span",
			tracer: neverTP,
			inputHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			hasParentTrace: true,
			wantWireHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
			wantConsumedHeaders: map[string][]string{
				"traceparent": {"00-" + incomingTraceID + "-" + producerSpanID + "-01"},
				"x-custom":    {"keep"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			drv, broker, q := newTraceTestDriver(t, tc.tracer)

			parentCtx := t.Context()
			if tc.hasParentTrace {
				parentCtx = drv.prop.Extract(parentCtx, headerCarrier(tc.inputHeaders))
			}

			msgJob := &testMessage{
				id:       "job-1",
				name:     "mail.login",
				groupID:  "mail",
				payload:  []byte(`{"email":"a@b.test"}`),
				headers:  maps.Clone(tc.inputHeaders),
				priority: 1,
			}
			require.NoError(t, drv.Push(parentCtx, msgJob))

			bodies := broker.capturedBodies()
			require.Len(t, bodies, 1)
			wireHeaders := decodeGobHeaders(t, bodies[0])
			require.Equal(t, tc.wantWireHeaders, wireHeaders)

			item := consumeSingleMessage(t, drv, broker, q)
			if len(tc.wantConsumedHeaders) == 0 {
				require.Empty(t, item.Headers())
				return
			}
			require.Equal(t, tc.wantConsumedHeaders, item.Headers())
		})
	}
}
