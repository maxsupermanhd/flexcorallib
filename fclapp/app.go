package fclapp

import (
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"

	"github.com/maxsupermanhd/lac/v2"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"gopkg.in/natefinch/lumberjack.v2"
)

type Application struct {
	Name   string
	Cfg    lac.Conf
	Logger zerolog.Logger

	ShouldClose     chan struct{}
	shouldCloseOnce sync.Once

	RunningRoutinesLock   sync.Mutex
	RunningRoutinesNotify chan struct{}
	RunningRoutines       []string
	routineCounter        atomic.Int64

	WRL WebRequestLogger
}

func NewApplication(name string) *Application {
	app := &Application{
		Name:            name,
		Cfg:             loadAppConfig(),
		ShouldClose:     make(chan struct{}),
		shouldCloseOnce: sync.Once{},
	}
	if app.Cfg.GetDBool(true, "logs") {
		app.Logger = log.Output(io.MultiWriter(
			zerolog.ConsoleWriter{Out: os.Stderr},
			&lumberjack.Logger{
				Filename: app.Cfg.GetDString("logs/"+name+".log", "logs", "filename"),
				MaxSize:  app.Cfg.GetDInt(100, "logs", "maxSize"),
				Compress: true,
			}))
	} else {
		app.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr})
	}
	app.Logger.Info().Msg(name + " starting up")
	return app
}

func WaitForShutdown() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	defer signal.Stop(c)
	<-c
}

func (app *Application) WaitForShutdown() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt)
	defer signal.Stop(c)
	var routinesC chan struct{}
	app.RunningRoutinesLock.Lock()
	if app.RunningRoutinesNotify == nil {
		app.RunningRoutinesNotify = make(chan struct{})
	}
	routinesC = app.RunningRoutinesNotify
	allExited := app.routineCounter.Load() > 0 && len(app.RunningRoutines) == 0
	app.RunningRoutinesLock.Unlock()
	if allExited {
		app.Logger.Info().Msg("all routines exited, shutting down")
		return
	}
	for {
		select {
		case <-routinesC:
			app.RunningRoutinesLock.Lock()
			l := len(app.RunningRoutines)
			routinesC = app.RunningRoutinesNotify
			app.RunningRoutinesLock.Unlock()
			if l == 0 {
				app.Logger.Info().Msg("all routines exited, shutting down")
				return
			}
		case <-app.ShouldClose:
			app.Logger.Info().Msg("shutdown called")
			return
		case <-c:
			return
		}
	}
}

func (app *Application) Shutdown() {
	app.shouldCloseOnce.Do(app.close)
}

func (app *Application) close() {
	close(app.ShouldClose)
}

func loadAppConfig() lac.Conf {
	p := flag.String("config", "config.json", "config path")
	flag.Parse()
	cfg, err := lac.FromFileJSON(*p)
	if errors.Is(err, os.ErrNotExist) {
		return lac.NewConf()
	}
	if err != nil {
		panic("error reading config: " + err.Error())
	}
	return cfg
}
