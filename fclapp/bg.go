package fclapp

import (
	"context"
	"slices"
	"time"
)

type AppBackgroundRoutine func(ctx context.Context)

func (app *Application) StartBackgroundRoutine(name string, fn AppBackgroundRoutine) (stop func()) {
	log := app.Logger.With().Str("name", name).Logger()

	app.RunningRoutinesLock.Lock()
	app.RunningRoutines = append(app.RunningRoutines, name)
	if app.RunningRoutinesNotify != nil {
		close(app.RunningRoutinesNotify)
	}
	app.RunningRoutinesNotify = make(chan struct{})
	app.RunningRoutinesLock.Unlock()

	ctx, ctxCancel := context.WithCancel(context.Background())
	routineDone := make(chan struct{})
	log.Info().Msg("background routine starting")
	go func() {
		fn(ctx)
		close(routineDone)
		app.RunningRoutinesLock.Lock()
		app.RunningRoutines = slices.DeleteFunc(app.RunningRoutines, func(e string) bool { return e == name })
		close(app.RunningRoutinesNotify)
		app.RunningRoutinesNotify = make(chan struct{})
		app.RunningRoutinesLock.Unlock()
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
