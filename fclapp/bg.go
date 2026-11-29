package fclapp

import (
	"context"
	"time"
)

type AppBackgroundRoutine func(ctx context.Context)

func (app *Application) StartBackgroundRoutine(name string, fn AppBackgroundRoutine) (stop func()) {
	log := app.Logger.With().Str("name", name).Logger()
	ctx, ctxCancel := context.WithCancel(context.Background())
	routineDone := make(chan struct{})
	log.Info().Msg("background routine starting")
	go func() {
		fn(ctx)
		close(routineDone)
		log.Info().Msg("background routine exited")
	}()
	return func() {
		cancelTime := time.Now()
		ctxCancel()
		for {
			select {
			case <-routineDone:
				return
			case <-time.After(6 * time.Second):
				log.Info().Dur("t", time.Since(cancelTime)).Msg("waiting for background routine to return")
			}
		}
	}
}
