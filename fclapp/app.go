package fclapp

import (
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"

	"github.com/maxsupermanhd/lac/v2"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"gopkg.in/natefinch/lumberjack.v2"
)

type Application struct {
	Name   string
	Cfg    lac.Conf
	Logger zerolog.Logger

	WRL WebRequestLogger
}

func NewApplication(name string) *Application {
	app := &Application{
		Name: name,
		Cfg:  loadAppConfig(),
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
	c := make(chan os.Signal)
	signal.Notify(c, os.Interrupt)
	<-c
}

func (app Application) WaitForShutdown() {
	c := make(chan os.Signal)
	signal.Notify(c, os.Interrupt)
	<-c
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
