package monitor

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// GinMiddleware 返回仅记录路由元数据、状态、字节数和耗时的 Gin 中间件，不读取请求或响应正文。
func (m *Manager) GinMiddleware() gin.HandlerFunc {
	if m == nil || !m.cfg.Enabled {
		return func(c *gin.Context) { c.Next() }
	}
	return func(c *gin.Context) {
		started := time.Now()
		c.Next()
		route := c.FullPath()
		if route == "" {
			route = "<unmatched>"
		}
		if m.excluded(route, m.cfg.Exclude.HTTPPaths) {
			return
		}
		requestBytes := c.Request.ContentLength
		if requestBytes < 0 {
			requestBytes = 0
		}
		responseBytes := int64(c.Writer.Size())
		if responseBytes < 0 {
			responseBytes = 0
		}
		m.enqueue(m.newCall(c.Request.Context(), "server", "http", route, c.Request.Method, c.Writer.Status(), "", time.Since(started), requestBytes, responseBytes))
	}
}

// WrapHTTP 包装原生 HTTP Handler；优先使用 Go 1.22 Request.Pattern 作为低基数路由。
func (m *Manager) WrapHTTP(next http.Handler) http.Handler {
	if m == nil || !m.cfg.Enabled {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		recorder := &countingResponseWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(recorder, r)
		route := r.Pattern
		if route == "" {
			route = "<unmatched>"
		} else {
			route = strings.TrimPrefix(route, r.Method+" ")
		}
		if m.excluded(route, m.cfg.Exclude.HTTPPaths) {
			return
		}
		requestBytes := r.ContentLength
		if requestBytes < 0 {
			requestBytes = 0
		}
		m.enqueue(m.newCall(r.Context(), "server", "http", route, r.Method, recorder.status, "", time.Since(started), requestBytes, recorder.bytes))
	})
}

// UnaryClientInterceptor 记录 gRPC Unary 客户端调用。
func (m *Manager) UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	if m == nil || !m.cfg.Enabled {
		return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
	}
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		started := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		if !m.excluded(method, m.cfg.Exclude.GRPCMethods) {
			m.enqueue(m.newCall(ctx, "client", "grpc", method, "", 0, status.Code(err).String(), time.Since(started), messageSize(req), messageSize(reply)))
		}
		return err
	}
}

// UnaryServerInterceptor 记录 gRPC Unary 服务端调用。
func (m *Manager) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	if m == nil || !m.cfg.Enabled {
		return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(ctx, req)
		}
	}
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		started := time.Now()
		reply, err := handler(ctx, req)
		if !m.excluded(info.FullMethod, m.cfg.Exclude.GRPCMethods) {
			m.enqueue(m.newCall(ctx, "server", "grpc", info.FullMethod, "", 0, status.Code(err).String(), time.Since(started), messageSize(req), messageSize(reply)))
		}
		return reply, err
	}
}

func (m *Manager) newCall(ctx context.Context, direction, protocol, route, method string, statusCode int, grpcCode string, duration time.Duration, requestBytes, responseBytes int64) callRawRow {
	return callRawRow{Direction: truncate(direction, 8), Protocol: truncate(protocol, 8), Route: truncate(route, 255), Method: truncate(method, 16), StatusCode: statusCode, GRPCCode: truncate(grpcCode, 32), DurationMs: float64(duration.Microseconds()) / 1000, RequestBytes: requestBytes, ResponseBytes: responseBytes, RequestID: truncate(m.options.requestID(ctx), 64), TraceID: truncate(m.options.traceID(ctx), 128), CalledAt: time.Now()}
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	end := limit
	for end > 0 && (value[end]&0xc0) == 0x80 {
		end--
	}
	return value[:end]
}

func (m *Manager) excluded(value string, rules []string) bool {
	for _, rule := range rules {
		rule = strings.TrimSpace(rule)
		if rule == value || (strings.HasSuffix(rule, "*") && strings.HasPrefix(value, strings.TrimSuffix(rule, "*"))) {
			return true
		}
	}
	return false
}
func messageSize(value any) int64 {
	if message, ok := value.(proto.Message); ok && message != nil {
		return int64(proto.Size(message))
	}
	return 0
}

type countingResponseWriter struct {
	http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

func (w *countingResponseWriter) WriteHeader(status int) {
	if w.wroteHeader {
		return
	}
	w.wroteHeader = true
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
func (w *countingResponseWriter) Write(data []byte) (int, error) {
	w.wroteHeader = true
	n, err := w.ResponseWriter.Write(data)
	w.bytes += int64(n)
	return n, err
}
func (w *countingResponseWriter) Flush() {
	w.wroteHeader = true
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}
func (w *countingResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return hijacker.Hijack()
}
func (w *countingResponseWriter) Push(target string, opts *http.PushOptions) error {
	if pusher, ok := w.ResponseWriter.(http.Pusher); ok {
		return pusher.Push(target, opts)
	}
	return http.ErrNotSupported
}
func (w *countingResponseWriter) ReadFrom(reader io.Reader) (int64, error) {
	if rf, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		n, err := rf.ReadFrom(reader)
		w.bytes += n
		return n, err
	}
	return io.Copy(struct{ io.Writer }{w}, reader)
}

func (w *countingResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
