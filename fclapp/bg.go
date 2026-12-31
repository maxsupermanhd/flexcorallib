package fclapp

import (
	"context"
	"slices"
	"strconv"
	"time"
)

type AppBackgroundRoutine func(ctx context.Context)

func (app *Application) StartBackgroundRoutine(name string, fn AppBackgroundRoutine) (stop func()) {
	app.RunningRoutinesLock.Lock()
	name += "-" + strconv.FormatInt(app.routineCounter.Add(1), 10)
	app.RunningRoutines = append(app.RunningRoutines, name)
	if app.RunningRoutinesNotify != nil {
		close(app.RunningRoutinesNotify)
	}
	app.RunningRoutinesNotify = make(chan struct{})
	app.RunningRoutinesLock.Unlock()

	log := app.Logger.With().Str("name", name).Logger()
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
