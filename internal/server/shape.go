package server

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
)

// ShapeOptions limits the whole chat request. Images are never deduplicated or replaced.
type ShapeOptions struct {
	MaxBytes  int64
	MaxImages int
}

const defaultShapeMaxImages = 64

func ShapeOptionsFromEnv() ShapeOptions {
	var o ShapeOptions
	if n, err := strconv.ParseInt(strings.TrimSpace(os.Getenv("WB2A_SHAPE_MAX_BYTES")), 10, 64); err == nil && n > 0 {
		o.MaxBytes = n
	}
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv("WB2A_SHAPE_MAX_IMAGES"))); err == nil && n > 0 {
		o.MaxImages = n
	} else {
		o.MaxImages = defaultShapeMaxImages
	}
	return o
}

var shapeCounters struct {
	requests, imagesIn, overBudget atomic.Int64
}

// Keep the old status keys for clients that read them.
func ShapeStats() map[string]int64 {
	return map[string]int64{
		"requests": shapeCounters.requests.Load(), "images_in": shapeCounters.imagesIn.Load(),
		"over_budget": shapeCounters.overBudget.Load(),
		"deduped":     0, "dropped": 0, "evicted": 0, "bytes_saved": 0,
	}
}

func (o ShapeOptions) overBudget(body []byte) bool {
	if o.MaxBytes <= 0 {
		return false
	}
	shapeCounters.requests.Add(1)
	if int64(len(body)) <= o.MaxBytes {
		images := countImageParts(body)
		shapeCounters.imagesIn.Add(int64(images))
		limit := o.MaxImages
		if limit <= 0 {
			limit = defaultShapeMaxImages
		}
		if images <= limit {
			return false
		}
	}
	shapeCounters.overBudget.Add(1)
	return true
}
