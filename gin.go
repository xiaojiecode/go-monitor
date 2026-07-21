package monitor

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

// GinOption customizes the optional HTTP registration layer.
type GinOption func(*ginOptions)

type ginOptions struct {
	prefix     string
	middleware []gin.HandlerFunc
}

// WithRoutePrefix sets the route group prefix. The default is /monitor.
func WithRoutePrefix(prefix string) GinOption {
	return func(options *ginOptions) {
		prefix = strings.TrimSpace(prefix)
		if prefix != "" {
			if !strings.HasPrefix(prefix, "/") {
				prefix = "/" + prefix
			}
			options.prefix = strings.TrimRight(prefix, "/")
		}
	}
}

// WithHostMiddleware adds host authentication or request context middleware to
// every monitor route. The monitor package never makes authorization decisions.
func WithHostMiddleware(middleware ...gin.HandlerFunc) GinOption {
	return func(options *ginOptions) { options.middleware = append(options.middleware, middleware...) }
}

// RegisterGin registers the standard monitor read API on a host Gin router.
// Routes are grouped under prefix and return JSON for both success and errors.
func RegisterGin(router gin.IRouter, query *QueryService, options ...GinOption) error {
	if router == nil {
		return errors.New("monitor gin router is nil")
	}
	if query == nil {
		return errors.New("monitor query service is nil")
	}
	config := ginOptions{prefix: "/monitor"}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	group := router.Group(config.prefix, config.middleware...)
	group.GET("/services", func(c *gin.Context) {
		value, err := query.DiscoverServices(c.Request.Context())
		writeResult(c, value, err)
	})
	group.GET("/services/:service/instances", func(c *gin.Context) {
		value, err := query.ListInstances(c.Request.Context(), c.Param("service"))
		writeResult(c, value, err)
	})
	group.GET("/services/:service/resources", func(c *gin.Context) {
		var request metricHTTPQuery
		if err := request.bind(c); err != nil {
			writeResult(c, nil, err)
			return
		}
		value, err := query.QueryResources(c.Request.Context(), request.metric())
		writeResult(c, value, err)
	})
	group.GET("/services/:service/databases", func(c *gin.Context) {
		var request metricHTTPQuery
		if err := request.bind(c); err != nil {
			writeResult(c, nil, err)
			return
		}
		value, err := query.QueryDB(c.Request.Context(), request.metric())
		writeResult(c, value, err)
	})
	group.GET("/services/:service/calls/series", func(c *gin.Context) {
		var request callHTTPQuery
		if err := request.bind(c); err != nil {
			writeResult(c, nil, err)
			return
		}
		value, err := query.QueryCallSeries(c.Request.Context(), request.call())
		writeResult(c, value, err)
	})
	group.GET("/services/:service/calls", func(c *gin.Context) {
		var request callHTTPQuery
		if err := request.bind(c); err != nil {
			writeResult(c, nil, err)
			return
		}
		callQuery := request.call()
		value, err := query.ListCalls(c.Request.Context(), callQuery)
		limit := callQuery.Limit
		if limit <= 0 {
			limit = 100
		} else if limit > 500 {
			limit = 500
		}
		offset := callQuery.Offset
		if offset < 0 {
			offset = 0
		}
		writeResult(c, gin.H{"items": value, "limit": limit, "offset": offset, "hasMore": len(value) == limit}, err)
	})
	return nil
}

type metricHTTPQuery struct {
	service, start, end, dimension, metricName string
	sessions                                   []string
}

func (q *metricHTTPQuery) bind(c *gin.Context) error {
	q.service, q.start, q.end = c.Param("service"), c.Query("start"), c.Query("end")
	if q.service == "" {
		q.service = c.Query("service")
	}
	if q.service == "" {
		q.service = c.Query("serviceKey")
	}
	q.dimension, q.metricName, q.sessions = c.Query("dimension"), c.Query("metric"), c.QueryArray("sessionId")
	if q.start == "" || q.end == "" {
		return invalidHTTP("start and end are required")
	}
	if _, err := parseHTTPTime(q.start); err != nil {
		return err
	}
	if _, err := parseHTTPTime(q.end); err != nil {
		return err
	}
	return nil
}

func (q metricHTTPQuery) metric() MetricQuery {
	start, _ := parseHTTPTime(q.start)
	end, _ := parseHTTPTime(q.end)
	return MetricQuery{ServiceKey: q.service, TimeRange: TimeRange{Start: start, End: end}, SessionIDs: q.sessions, Dimension: q.dimension, Metric: q.metricName}
}

type callHTTPQuery struct {
	metricHTTPQuery
	direction, protocol, route, method, grpcCode string
	status, limit, offset                        int
}

func (q *callHTTPQuery) bind(c *gin.Context) error {
	if err := q.metricHTTPQuery.bind(c); err != nil {
		return err
	}
	q.direction, q.protocol, q.route, q.method, q.grpcCode = c.Query("direction"), c.Query("protocol"), c.Query("route"), c.Query("method"), c.Query("grpcCode")
	var err error
	q.status, err = parseIntQuery(c.Query("statusCode"))
	if err != nil {
		return invalidHTTP("statusCode must be an integer")
	}
	q.limit, err = parseIntQuery(c.Query("limit"))
	if err != nil {
		return invalidHTTP("limit must be an integer")
	}
	q.offset, err = parseIntQuery(c.Query("offset"))
	if err != nil {
		return invalidHTTP("offset must be an integer")
	}
	return nil
}

func (q callHTTPQuery) call() CallQuery {
	metric := q.metricHTTPQuery.metric()
	return CallQuery{ServiceKey: metric.ServiceKey, TimeRange: metric.TimeRange, SessionIDs: metric.SessionIDs, Direction: q.direction, Protocol: q.protocol, Route: q.route, Method: q.method, GRPCCode: q.grpcCode, StatusCode: q.status, Limit: q.limit, Offset: q.offset}
}

type httpQueryError struct{ message string }

func (e *httpQueryError) Error() string { return e.message }
func invalidHTTP(message string) error  { return &httpQueryError{message: message} }

func parseHTTPTime(value string) (time.Time, error) {
	if parsed, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return parsed, nil
	}
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return time.Time{}, invalidHTTP("time must be RFC3339 or Unix seconds")
	}
	return time.Unix(seconds, 0), nil
}

func parseIntQuery(value string) (int, error) {
	if value == "" {
		return 0, nil
	}
	parsed, err := strconv.Atoi(value)
	return parsed, err
}

func writeResult(c *gin.Context, value any, err error) {
	if err == nil {
		c.JSON(http.StatusOK, gin.H{"data": value})
		return
	}
	statusCode := http.StatusInternalServerError
	code := "internal_error"
	if errors.Is(err, ErrStoreUnavailable) {
		statusCode, code = http.StatusServiceUnavailable, "store_unavailable"
	} else if errors.Is(err, ErrInvalidQuery) || errors.As(err, new(*httpQueryError)) {
		statusCode, code = http.StatusBadRequest, "invalid_query"
	} else if errors.Is(err, ErrServiceNotFound) {
		statusCode, code = http.StatusNotFound, "service_not_found"
	}
	c.JSON(statusCode, gin.H{"error": gin.H{"code": code, "message": err.Error()}})
}
