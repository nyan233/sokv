package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/nyan233/sokv"
)

type witness struct {
	Initial int64 `json:"initial_seq"`
	Sent    int64 `json:"committed_messages"`
}

func verifyWrites(ctx context.Context, db *sql.DB, l layout, witnesses map[int64]witness) error {
	conv, err := db.PrepareContext(ctx, conversationPointSQL)
	if err != nil {
		return err
	}
	defer conv.Close()
	point, err := db.PrepareContext(ctx, messagePointSQL)
	if err != nil {
		return err
	}
	defer point.Close()
	for id, w := range witnesses {
		var seq, unread int64
		if err := conv.QueryRowContext(ctx, id).Scan(&seq, &unread); err != nil {
			return err
		}
		if seq != w.Initial+w.Sent || unread < 0 || unread > seq-l.Messages {
			return fmt.Errorf("conversation %d has seq=%d unread=%d; initial=%d sends=%d", id, seq, unread, w.Initial, w.Sent)
		}
		var mid, c, crc int64
		var body string
		if err := point.QueryRowContext(ctx, messageID(l, id, seq)).Scan(&mid, &c, &crc, &body); err != nil {
			return err
		}
		if mid != messageID(l, id, seq) || c != id {
			return errors.New("committed message witness mismatch")
		}
		if err := verifyMessage(l, mid, c, crc, body); err != nil {
			return err
		}
	}
	return nil
}

func suite(ctx context.Context, kv *sokv.DB, c config, g *budgetGuard, e *events) error {
	cases, err := matrix(c.matrix)
	if err != nil {
		return err
	}
	all := make(map[int64]witness)
	witnessPath := filepath.Join(c.root, "witnesses.json")
	if b, err := os.ReadFile(witnessPath); err == nil {
		if err = json.Unmarshal(b, &all); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for round := 1; round <= c.rounds; round++ {
		order := slices.Clone(cases)
		if round%2 == 0 {
			slices.Reverse(order)
		}
		for _, counts := range order {
			w, err := prepare(ctx, kv, c.layout, counts[0], counts[1])
			if err != nil {
				return err
			}
			plans, err := w.plans(ctx)
			if err != nil {
				w.close()
				return err
			}
			e.emit("case_start", map[string]any{"round": round, "readers": counts[0], "writers": counts[1], "locality": c.locality, "plans": plans, "warmup_seconds": c.warmup.Seconds(), "duration_seconds": c.duration.Seconds()})
			var warm phaseResult
			if c.warmup > 0 {
				warm, err = phase(ctx, kv, w, c, g, counts, c.warmup, uint64(round)*1000+1)
			}
			var measured phaseResult
			if err == nil {
				measured, err = phase(ctx, kv, w, c, g, counts, c.duration, uint64(round)*1000+2)
			}
			if err == nil {
				err = verifyWrites(ctx, w.read, c.layout, w.sent)
			}
			for id, new := range w.sent {
				old, exists := all[id]
				if exists && old.Initial+old.Sent != new.Initial {
					err = errors.Join(err, fmt.Errorf("conversation %d witness continuity failed", id))
				}
				if !exists {
					old.Initial = new.Initial
				}
				old.Sent += new.Sent
				all[id] = old
			}
			b, encodeErr := json.Marshal(all)
			if encodeErr == nil {
				encodeErr = os.WriteFile(witnessPath, append(b, '\n'), 0600)
			}
			disk, diskErr := g.snapshot()
			err = errors.Join(err, encodeErr, diskErr, w.close())
			e.emit("case_result", map[string]any{"round": round, "readers": counts[0], "writers": counts[1], "locality": c.locality, "maintenance": c.maintenance, "warmup": warm, "measurement": measured, "disk": disk, "sokv": kv.Stats(), "verified_conversations": len(w.sent), "error": errorText(err)})
			if err != nil {
				return err
			}
		}
	}
	e.emit("suite_complete", map[string]any{"rounds": c.rounds, "cases_per_round": len(cases), "touched_conversations": len(all)})
	return nil
}

func verifySaved(ctx context.Context, db *sql.DB, l layout, root string, e *events) error {
	b, err := os.ReadFile(filepath.Join(root, "witnesses.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	witnesses := make(map[int64]witness)
	if err = json.Unmarshal(b, &witnesses); err != nil {
		return err
	}
	start := time.Now()
	if err = verifyWrites(ctx, db, l, witnesses); err != nil {
		return err
	}
	var sent int64
	for _, w := range witnesses {
		sent += w.Sent
	}
	e.emit("write_validation", map[string]any{"seconds": time.Since(start).Seconds(), "conversations": len(witnesses), "committed_sends": sent})
	return nil
}
