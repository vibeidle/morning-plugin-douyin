package store

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	maxEstimateHourDays = 366
	maxEstimateHours    = maxEstimateHourDays * 24 // 8784
	maxEstimateDayDays  = 3660
)

// EstimateQuery defines parameters for real-time message volume estimation.
type EstimateQuery struct {
	SessionID string
	Start     string
	End       string
	G         string
	Now       time.Time
	Location  *time.Location
}

// EstimateCounts holds aggregated counts across a bucket or entire estimate range.
type EstimateCounts struct {
	Messages  int64            `json:"messages"`
	TextBytes int64            `json:"textBytes"`
	Types     map[string]int64 `json:"types"`
}

// EstimateBucket represents a nonempty half-open time bucket [Start, End).
type EstimateBucket struct {
	Start     time.Time        `json:"start"`
	End       time.Time        `json:"end"`
	Messages  int64            `json:"messages"`
	TextBytes int64            `json:"textBytes"`
	Types     map[string]int64 `json:"types"`
}

// MessageEstimate holds complete bucketed counts for a session timeline window.
type MessageEstimate struct {
	G     string           `json:"g"`
	Start time.Time        `json:"start"`
	End   time.Time        `json:"end"`
	Total EstimateCounts   `json:"total"`
	Items []EstimateBucket `json:"items"`
}

// EstimateMessages aggregates visible=1 messages in real time by hour or local-timezone day.
// Returns ErrCoverageIncomplete if requested start precedes oldest_covered_time_ms while history_exhausted=0.
func (s *Store) EstimateMessages(ctx context.Context, query EstimateQuery) (MessageEstimate, error) {
	query.SessionID = strings.TrimSpace(query.SessionID)
	if query.SessionID == "" {
		return MessageEstimate{}, fmt.Errorf("%w: sessionID is required", ErrInvalidArgument)
	}
	if query.G != "" && query.G != "hour" && query.G != "day" {
		return MessageEstimate{}, fmt.Errorf("%w: g must be hour or day", ErrInvalidArgument)
	}

	loc := query.Location
	if loc == nil {
		loc = time.Local
	}
	now := query.Now
	if now.IsZero() {
		now = time.Now()
	}
	now = now.In(loc)

	parsedStart, hasStart, err := parseEstimateBound(query.Start, loc)
	if err != nil {
		return MessageEstimate{}, err
	}
	parsedEnd, hasEnd, err := parseEstimateBound(query.End, loc)
	if err != nil {
		return MessageEstimate{}, err
	}
	if hasStart && hasEnd && !parsedStart.Before(parsedEnd) {
		return MessageEstimate{}, fmt.Errorf("%w: start must precede end", ErrInvalidArgument)
	}

	conv, err := s.GetConversation(ctx, query.SessionID)
	if err != nil {
		return MessageEstimate{}, err
	}

	maxEnd := floorEstimateHour(now, loc).Add(time.Hour)
	if hasStart && !parsedStart.Before(maxEnd) {
		return MessageEstimate{}, fmt.Errorf("%w: start must precede end of current hour", ErrInvalidArgument)
	}
	rawEnd := maxEnd
	if hasEnd && parsedEnd.Before(maxEnd) {
		rawEnd = parsedEnd
	}

	g := query.G
	if g == "" {
		if !hasStart {
			g = "day"
		} else {
			hStart := floorEstimateHour(parsedStart, loc)
			hEnd := ceilEstimateHour(rawEnd, loc)
			if hEnd.After(maxEnd) {
				hEnd = maxEnd
			}
			if hEnd.Sub(hStart) < 24*time.Hour {
				g = "hour"
			} else {
				g = "day"
			}
		}
	}

	// M3 completeness guard: never return partial statistics when local coverage does not cover requested start.
	if !conv.HistoryExhausted {
		if conv.HeadCoveredTimeMS == 0 || !hasStart {
			return MessageEstimate{}, ErrCoverageIncomplete
		}
		alignedStart := alignEstimateFloor(parsedStart, g, loc)
		if alignedStart.UnixMilli() < conv.OldestCoveredTimeMS || parsedStart.UnixMilli() < conv.OldestCoveredTimeMS {
			return MessageEstimate{}, ErrCoverageIncomplete
		}
	}

	effEnd := alignEstimateCeil(rawEnd, g, loc)
	if effEnd.After(maxEnd) {
		effEnd = maxEnd
	}

	var rawStart time.Time
	if hasStart {
		rawStart = parsedStart
	} else {
		var earliestMS sql.NullInt64
		if hasEnd {
			err = s.db.QueryRowContext(ctx, `
				SELECT MIN(timestamp_ms)
				FROM messages
				WHERE conv_id = ? AND visible = 1 AND timestamp_ms > 0 AND timestamp_ms < ?
			`, query.SessionID, effEnd.UnixMilli()).Scan(&earliestMS)
		} else {
			err = s.db.QueryRowContext(ctx, `
				SELECT MIN(timestamp_ms)
				FROM messages
				WHERE conv_id = ? AND visible = 1 AND timestamp_ms > 0
			`, query.SessionID).Scan(&earliestMS)
		}
		if err != nil {
			return MessageEstimate{}, fmt.Errorf("store: query earliest message for estimate: %w", err)
		}
		if !earliestMS.Valid || earliestMS.Int64 <= 0 {
			return emptyEstimate(g, stepEstimateBack(effEnd, g), effEnd), nil
		}
		rawStart = time.UnixMilli(earliestMS.Int64).In(loc)
	}

	effStart := alignEstimateFloor(rawStart, g, loc)
	if !effStart.Before(effEnd) {
		effStart = stepEstimateBack(effEnd, g)
	}

	if err := validateEstimateSpan(g, effStart, effEnd); err != nil {
		return MessageEstimate{}, err
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT timestamp_ms, msg_type, text_bytes
		FROM messages
		WHERE conv_id = ? AND visible = 1 AND timestamp_ms >= ? AND timestamp_ms < ? AND timestamp_ms > 0
		ORDER BY timestamp_ms ASC
	`, query.SessionID, effStart.UnixMilli(), effEnd.UnixMilli())
	if err != nil {
		return MessageEstimate{}, fmt.Errorf("store: query messages for estimate: %w", err)
	}
	defer rows.Close()

	buckets := make(map[int64]*EstimateBucket)
	keys := make([]int64, 0)
	total := EstimateCounts{Types: make(map[string]int64)}

	for rows.Next() {
		var (
			tsMS      int64
			msgType   string
			textBytes int64
		)
		if err := rows.Scan(&tsMS, &msgType, &textBytes); err != nil {
			return MessageEstimate{}, fmt.Errorf("store: scan estimate row: %w", err)
		}
		ts := time.UnixMilli(tsMS).In(loc)
		var bucketStart time.Time
		if g == "hour" {
			idx := int64(ts.Sub(effStart) / time.Hour)
			bucketStart = effStart.Add(time.Duration(idx) * time.Hour).In(loc)
		} else {
			bucketStart = floorEstimateDay(ts, loc)
		}
		key := bucketStart.UnixNano()
		item := buckets[key]
		if item == nil {
			bucketEnd := stepEstimateForward(bucketStart, g)
			if bucketEnd.After(effEnd) {
				bucketEnd = effEnd
			}
			item = &EstimateBucket{
				Start: bucketStart,
				End:   bucketEnd,
				Types: make(map[string]int64),
			}
			buckets[key] = item
			keys = append(keys, key)
		}
		kind := normalizeEstimateType(msgType)
		item.Messages++
		item.Types[kind]++
		total.Messages++
		total.Types[kind]++
		if kind == "text" && textBytes > 0 {
			item.TextBytes += textBytes
			total.TextBytes += textBytes
		}
	}
	if err := rows.Err(); err != nil {
		return MessageEstimate{}, fmt.Errorf("store: iterate estimate rows: %w", err)
	}

	if len(keys) == 0 {
		return emptyEstimate(g, effStart, effEnd), nil
	}

	slices.Sort(keys)
	items := make([]EstimateBucket, 0, len(keys))
	for _, k := range keys {
		items = append(items, *buckets[k])
	}
	return MessageEstimate{
		G:     g,
		Start: effStart,
		End:   effEnd,
		Total: total,
		Items: items,
	}, nil
}

func emptyEstimate(g string, start, end time.Time) MessageEstimate {
	return MessageEstimate{
		G:     g,
		Start: start,
		End:   end,
		Total: EstimateCounts{Types: make(map[string]int64)},
		Items: make([]EstimateBucket, 0),
	}
}

func parseEstimateBound(raw string, loc *time.Location) (time.Time, bool, error) {
	if raw == "" {
		return time.Time{}, false, nil
	}
	if parsed, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		if parsed.Year() < 1 || parsed.Year() > 9999 {
			return time.Time{}, false, fmt.Errorf("%w: year out of range", ErrInvalidArgument)
		}
		return parsed.In(loc), true, nil
	}
	if len(raw) == len(time.DateOnly) {
		if parsed, err := time.ParseInLocation(time.DateOnly, raw, loc); err == nil {
			if parsed.Year() < 1 || parsed.Year() > 9999 {
				return time.Time{}, false, fmt.Errorf("%w: year out of range", ErrInvalidArgument)
			}
			return parsed, true, nil
		}
	}
	return time.Time{}, false, fmt.Errorf("%w: invalid estimate time bound %q", ErrInvalidArgument, raw)
}

func floorEstimateHour(t time.Time, loc *time.Location) time.Time {
	tl := t.In(loc)
	subHour := time.Duration(tl.Minute())*time.Minute +
		time.Duration(tl.Second())*time.Second +
		time.Duration(tl.Nanosecond())
	return tl.Add(-subHour)
}

func ceilEstimateHour(t time.Time, loc *time.Location) time.Time {
	f := floorEstimateHour(t, loc)
	if f.Equal(t) {
		return f
	}
	return f.Add(time.Hour)
}

func floorEstimateDay(t time.Time, loc *time.Location) time.Time {
	t = t.In(loc)
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, loc)
}

func ceilEstimateDay(t time.Time, loc *time.Location) time.Time {
	f := floorEstimateDay(t, loc)
	if f.Equal(t) {
		return f
	}
	return f.AddDate(0, 0, 1)
}

func alignEstimateFloor(t time.Time, g string, loc *time.Location) time.Time {
	if g == "hour" {
		return floorEstimateHour(t, loc)
	}
	return floorEstimateDay(t, loc)
}

func alignEstimateCeil(t time.Time, g string, loc *time.Location) time.Time {
	if g == "hour" {
		return ceilEstimateHour(t, loc)
	}
	return ceilEstimateDay(t, loc)
}

func stepEstimateForward(t time.Time, g string) time.Time {
	if g == "hour" {
		return t.Add(time.Hour)
	}
	return t.AddDate(0, 0, 1)
}

func stepEstimateBack(t time.Time, g string) time.Time {
	if g == "hour" {
		return t.Add(-time.Hour)
	}
	return t.AddDate(0, 0, -1)
}

func validateEstimateSpan(g string, start, end time.Time) error {
	if g == "hour" {
		if end.Sub(start) > maxEstimateHours*time.Hour {
			return fmt.Errorf("%w: hour estimate span exceeds %d hours", ErrInvalidArgument, maxEstimateHours)
		}
		return nil
	}
	if end.After(start.AddDate(0, 0, maxEstimateDayDays)) {
		return fmt.Errorf("%w: day estimate span exceeds %d days", ErrInvalidArgument, maxEstimateDayDays)
	}
	return nil
}

func normalizeEstimateType(msgType string) string {
	switch msgType {
	case "text", "image", "voice", "video", "file", "sticker", "link",
		"location", "contact", "forward", "mixed", "system", "recall", "other":
		return msgType
	default:
		return "other"
	}
}
