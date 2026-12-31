package fclapp

import (
	"context"
	"io"
	"net/http"
)

type templComponent interface {
	Render(ctx context.Context, w io.Writer) error
}

// templ err gets eaten
func (app *Application) CompRenderFn(f func(w http.ResponseWriter, r *http.Request) templComponent) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		c := f(w, r)
		if c != nil {
			err := c.Render(r.Context(), w)
			if err != nil {
				app.Logger.Err(err).Msg("comp render")
			}
		}
	}
}

// templ err gets eaten
func (app *Application) CompRender(c templComponent) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		err := c.Render(r.Context(), w)
		if err != nil {
			app.Logger.Err(err).Msg("comp render")
		}
	}
}
