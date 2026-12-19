// Package accesslog implements file/stdout access logging with a subset of
// Envoy's command operators. It maps to source/common/access_log.
package accesslog

import (
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go-voy/pkg/config"
	"go-voy/pkg/streaminfo"
)

// HeaderMap is the header view passed to a sink.
type HeaderMap = map[string][]string

// Sink receives one log record per completed stream.
type Sink interface {
	Log(info *streaminfo.StreamInfo, requestHeaders, responseHeaders HeaderMap)
	Close() error
}

// FileConfig is the typed config for the file access logger.
type FileConfig struct {
	Path   string `yaml:"path"`
	Format string `yaml:"format"`
}

const defaultFormat = `[%START_TIME%] "%REQ(:METHOD)% %REQ(:PATH)% %PROTOCOL%" %RESPONSE_CODE% %RESPONSE_FLAGS% %BYTES_RECEIVED% %BYTES_SENT% %DURATION%ms "%DOWNSTREAM_REMOTE_ADDRESS%" "%UPSTREAM_HOST%" "%REQ(X-REQUEST-ID)%"` + "\n"

// NewSinks builds access loggers from config.
func NewSinks(cfgs []config.AccessLogConfig) ([]Sink, error) {
	sinks := make([]Sink, 0, len(cfgs))
	for i, cfg := range cfgs {
		switch cfg.Name {
		case "envoy.access_loggers.file", "envoy.access_loggers.stdout", "":
		default:
			return nil, fmt.Errorf("access_log[%d]: unsupported logger %q", i, cfg.Name)
		}
		var fileCfg FileConfig
		if err := cfg.Decode(&fileCfg); err != nil {
			return nil, fmt.Errorf("access_log[%d]: %w", i, err)
		}
		sink, err := newFileSink(fileCfg)
		if err != nil {
			return nil, fmt.Errorf("access_log[%d]: %w", i, err)
		}
		sinks = append(sinks, sink)
	}
	return sinks, nil
}

type fileSink struct {
	mu        sync.Mutex
	writer    io.Writer
	closer    io.Closer
	formatter *formatter
}

func newFileSink(cfg FileConfig) (*fileSink, error) {
	format := cfg.Format
	if format == "" {
		format = defaultFormat
	}
	sink := &fileSink{
		writer:    os.Stdout,
		formatter: newFormatter(format),
	}
	if cfg.Path != "" && cfg.Path != "-" && !strings.EqualFold(cfg.Path, "stdout") && !strings.EqualFold(cfg.Path, "/dev/stdout") {
		if dir := filepath.Dir(cfg.Path); dir != "." && dir != "" {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, err
			}
		}
		file, err := os.OpenFile(cfg.Path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, err
		}
		sink.writer = file
		sink.closer = file
	}
	return sink, nil
}

func (s *fileSink) Log(info *streaminfo.StreamInfo, requestHeaders, responseHeaders HeaderMap) {
	line := s.formatter.format(info, requestHeaders, responseHeaders)
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = io.WriteString(s.writer, line)
}

func (s *fileSink) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closer != nil {
		return s.closer.Close()
	}
	return nil
}

type segment struct {
	literal string
	command string
}

type formatter struct {
	segments []segment
}

func newFormatter(format string) *formatter {
	f := &formatter{}
	remaining := format
	for {
		start := strings.Index(remaining, "%")
		if start < 0 {
			if remaining != "" {
				f.segments = append(f.segments, segment{literal: remaining})
			}
			break
		}
		if start > 0 {
			f.segments = append(f.segments, segment{literal: remaining[:start]})
		}
		remaining = remaining[start+1:]
		end := strings.Index(remaining, "%")
		if end < 0 {
			f.segments = append(f.segments, segment{literal: "%" + remaining})
			break
		}
		f.segments = append(f.segments, segment{command: remaining[:end]})
		remaining = remaining[end+1:]
	}
	return f
}

func (f *formatter) format(info *streaminfo.StreamInfo, reqHeader, respHeader HeaderMap) string {
	var b strings.Builder
	for _, seg := range f.segments {
		if seg.literal != "" {
			b.WriteString(seg.literal)
			continue
		}
		b.WriteString(operator(seg.command, info, reqHeader, respHeader))
	}
	return b.String()
}

func operator(command string, info *streaminfo.StreamInfo, reqHeader, respHeader HeaderMap) string {
	command = strings.TrimSpace(command)
	upper := strings.ToUpper(command)
	switch upper {
	case "START_TIME":
		return info.StartTime.Format(time.RFC3339Nano)
	case "REQUEST_ID":
		return orDash(info.RequestID)
	case "PROTOCOL":
		return orDash(info.Protocol)
	case "RESPONSE_CODE":
		return strconv.Itoa(info.ResponseCode)
	case "RESPONSE_FLAGS", "RESPONSE_CODE_DETAILS":
		return orDash(info.FailureReason)
	case "DURATION":
		return strconv.FormatInt(info.Duration.Milliseconds(), 10)
	case "BYTES_RECEIVED":
		return strconv.FormatInt(info.BytesReceived, 10)
	case "BYTES_SENT":
		return strconv.FormatInt(info.BytesSent, 10)
	case "UPSTREAM_HOST":
		return orDash(info.UpstreamHost)
	case "UPSTREAM_CLUSTER", "UPSTREAM_CLUSTER_RAW":
		return orDash(info.UpstreamCluster)
	case "UPSTREAM_ATTEMPTS":
		return strconv.Itoa(info.Attempts)
	case "DOWNSTREAM_REMOTE_ADDRESS":
		return orDash(info.DownstreamRemote)
	case "DOWNSTREAM_REMOTE_ADDRESS_WITHOUT_PORT":
		if host, _, err := net.SplitHostPort(info.DownstreamRemote); err == nil {
			return orDash(host)
		}
		return orDash(info.DownstreamRemote)
	case "DOWNSTREAM_LOCAL_ADDRESS":
		return orDash(info.DownstreamLocal)
	case "ROUTE_NAME":
		return orDash(info.RouteName)
	case "VIRTUAL_HOST":
		return orDash(info.VirtualHost)
	}

	if strings.HasPrefix(upper, "REQ(") && strings.HasSuffix(upper, ")") {
		arg := command[4 : len(command)-1]
		if strings.EqualFold(arg, ":METHOD") {
			return orDash(info.Method)
		}
		if strings.EqualFold(arg, ":PATH") {
			return orDash(info.Path)
		}
		if strings.EqualFold(arg, ":AUTHORITY") {
			return orDash(info.Host)
		}
		return headerValue(reqHeader, arg)
	}
	if strings.HasPrefix(upper, "RESP(") && strings.HasSuffix(upper, ")") {
		arg := command[5 : len(command)-1]
		return headerValue(respHeader, arg)
	}
	return "-"
}

func headerValue(headers HeaderMap, name string) string {
	for key, values := range headers {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return values[0]
		}
	}
	return "-"
}

func orDash(value string) string {
	if value == "" {
		return "-"
	}
	return value
}
