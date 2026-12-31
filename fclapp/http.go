package fclapp

import (
	"bufio"
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func (app *Application) ListenAndServeHTTPRoutine(handler http.Handler) func(ctx context.Context) {
	return func(ctx context.Context) {
		listenAddr := app.Cfg.GetDString("0.0.0.0:40124", "http", "listenAddr")
		srv := http.Server{
			Addr:              listenAddr,
			Handler:           handler,
			ReadHeaderTimeout: time.Duration(app.Cfg.GetDInt(10, "http", "readHeaderTimeout")) * time.Second,
			ReadTimeout:       time.Duration(app.Cfg.GetDInt(30, "http", "readTimeout")) * time.Second,
			WriteTimeout:      time.Duration(app.Cfg.GetDInt(300, "http", "writeTimeout")) * time.Second,
		}

		wg := &sync.WaitGroup{}
		wg.Go(func() {
			log.Info().Str("addr", listenAddr).Msg("http server listening")
			err := srv.ListenAndServe()
			if !errors.Is(err, http.ErrServerClosed) {
				log.Err(err).Msg("http server closed")
			}
		})

		<-ctx.Done()

		shutdownCtx, shutdownCtxCancel := context.WithTimeout(context.Background(),
			time.Duration(app.Cfg.GetDInt(5, "http", "shutdownTimeout"))*time.Second)
		defer shutdownCtxCancel()
		err := srv.Shutdown(shutdownCtx)
		if err != nil {
			log.Err(err).Msg("http server shutdown")
		}
	}
}

type WebRequestLogger interface {
	LogWebRequest(f http.HandlerFunc) http.HandlerFunc
}

func (app *Application) LogWebRequest(f http.HandlerFunc) http.HandlerFunc {
	if app.WRL == nil {
		return f
	}
	return app.WRL.LogWebRequest(f)
}

type AsyncWebRequestLogger struct {
	GetAuth func(r *http.Request) string
	Logger  zerolog.Logger
}

var _ WebRequestLogger = &AsyncWebRequestLogger{}

func NewWebRequestLogger(logger zerolog.Logger, getAuth func(r *http.Request) string) *AsyncWebRequestLogger {
	ret := &AsyncWebRequestLogger{
		GetAuth: getAuth,
		Logger:  logger,
	}
	return ret
}

func (wrl *AsyncWebRequestLogger) LogWebRequest(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		startTime := time.Now()
		w2 := &httpResponseWriterCapturer{ResponseWriter: w}
		ip := ""
		li := strings.LastIndex(r.RemoteAddr, ":")
		if li == -1 {
			ip = r.RemoteAddr
		} else {
			ip = r.RemoteAddr[:li]
		}
		cfip := r.Header.Get("CF-Connecting-IP")
		if cfip != "" {
			ip = cfip
		}
		auth := ""
		if wrl.GetAuth != nil {
			auth = wrl.GetAuth(r)
		}
		handlerDone := make(chan struct{})
		go func() {
			select {
			case <-handlerDone:
				wrl.Logger.Info().Msgf("%15s %3d %7s %q %q %q",
					ip, w2.lastStatus.Load(), time.Since(startTime).Round(1*time.Millisecond).String(),
					r.URL.RequestURI(), r.UserAgent(), auth)
				return
			case <-time.After(500 * time.Millisecond):
				wrl.Logger.Info().Msgf("%15s %3d %7s %q %q %q",
					ip, w2.lastStatus.Load(), "hit",
					r.URL.RequestURI(), r.UserAgent(), auth)
			}
			<-handlerDone
			wrl.Logger.Info().Msgf("%15s %3d %7s %q %q %q",
				ip, w2.lastStatus.Load(), time.Since(startTime).Round(1*time.Millisecond).String(),
				r.URL.RequestURI(), r.UserAgent(), auth)
		}()
		defer close(handlerDone)
		f(w2, r)
	}
}

type httpResponseWriterCapturer struct {
	http.ResponseWriter
	lastStatus atomic.Int32
	http.Hijacker
	calledWrite  bool
	calledHeader bool
}

func (rc *httpResponseWriterCapturer) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return rc.ResponseWriter.(http.Hijacker).Hijack()
}

func (rc *httpResponseWriterCapturer) Unwrap() http.ResponseWriter {
	return rc.ResponseWriter
}

func (rc *httpResponseWriterCapturer) WriteHeader(statusCode int) {
	rc.lastStatus.Store(int32(statusCode))
	rc.calledHeader = true
	rc.ResponseWriter.WriteHeader(statusCode)
}

func (rc *httpResponseWriterCapturer) Write(b []byte) (int, error) {
	if !rc.calledWrite && !rc.calledHeader {
		rc.lastStatus.Store(200)
		rc.calledWrite = true
	}
	return rc.ResponseWriter.Write(b)
}
