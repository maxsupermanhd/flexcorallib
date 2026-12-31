package fcweb

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

func UrlValueInt(vals url.Values, name string) *int {
	if !vals.Has(name) {
		return nil
	}
	ret, err := strconv.Atoi(vals.Get(name))
	if err != nil {
		return nil
	}
	return &ret
}

func UrlValueIntOr(vals url.Values, name string, or int) int {
	if !vals.Has(name) {
		return or
	}
	ret, err := strconv.Atoi(vals.Get(name))
	if err != nil {
		return or
	}
	return ret
}

type templComponent interface {
	Render(ctx context.Context, w io.Writer) error
}

// templ err gets eaten
func CompRenderFn(f func(w http.ResponseWriter, r *http.Request) templComponent) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		c := f(w, r)
		if c != nil {
			c.Render(r.Context(), w)
		}
	}
}

// templ err gets eaten
func CompRender(c templComponent) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		c.Render(r.Context(), w)
	}
}
