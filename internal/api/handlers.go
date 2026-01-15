package api

import (
	"encoding/json"
	"net/http"

	"kv-store/internal/storage"
)

type Handler struct {
	Store *storage.Store
}

func NewHandler(store *storage.Store) *Handler {
	return &Handler{Store: store}
}

// POST /put
func (h *Handler) Put(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := h.Store.Put(req.Key, req.Value); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// POST /batchPut
func (h *Handler) BatchPut(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Keys   []string `json:"keys"`
		Values []string `json:"values"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if len(req.Keys) != len(req.Values) {
		http.Error(w, "keys and values length mismatch", http.StatusBadRequest)
		return
	}

	if err := h.Store.BatchPut(req.Keys, req.Values); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusOK)
}

// GET /get?key=a
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")

	rec, ok := h.Store.Get(key)
	if !ok {
		http.NotFound(w, r)
		return
	}

	json.NewEncoder(w).Encode(map[string]string{
		"key":   key,
		"value": rec.Value,
	})
}

// DELETE /delete?key=a
func (h *Handler) Delete(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if err := h.Store.Delete(key); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// GET /range?start=a&end=z
func (h *Handler) Range(w http.ResponseWriter, r *http.Request) {
	start := r.URL.Query().Get("start")
	end := r.URL.Query().Get("end")

	result := h.Store.Range(start, end)
	json.NewEncoder(w).Encode(result)
}
