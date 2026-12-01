//
// Copyright (c) 2021 Snowplow Analytics Ltd. All rights reserved.
//
// This program is licensed to you under the Apache License Version 2.0,
// and you may not use this file except in compliance with the Apache License Version 2.0.
// You may obtain a copy of the Apache License Version 2.0 at http://www.apache.org/licenses/LICENSE-2.0.
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the Apache License Version 2.0 is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the Apache License Version 2.0 for the specific language governing permissions and limitations there under.
//

package analytics

import (
	stdjson "encoding/json" // aliased: the package declares its own `json` (jsoniter config)
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// largeInteger is above 2^53, so it would be rounded if decoded as float64 (to 3557484594999591000).
const largeInteger = "3557484594999590728"

var largeIntegerData = `{"top":` + largeInteger + `,"nested":{"value":` + largeInteger + `},"list":[` + largeInteger + `]}`

var largeIntegerUnstruct = `{"schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0","data":{"schema":"iglu:com.acme/big_numbers/jsonschema/1-0-0","data":` + largeIntegerData + `}}`

var largeIntegerContexts = `{"schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0","data":[{"schema":"iglu:com.acme/big_numbers/jsonschema/1-0-0","data":` + largeIntegerData + `}]}`

func largeIntegerEvent() ParsedEvent {
	event := make(ParsedEvent, len(fullEvent))
	copy(event, fullEvent)
	event[indexMap["unstruct_event"]] = largeIntegerUnstruct
	event[indexMap["contexts"]] = largeIntegerContexts
	return event
}

func TestLargeIntegersPreserved(t *testing.T) {
	event := largeIntegerEvent()
	expectedNumber := stdjson.Number(largeInteger)
	expectedData := map[string]any{
		"top":    expectedNumber,
		"nested": map[string]any{"value": expectedNumber},
		"list":   []any{expectedNumber},
	}

	t.Run("ToMap", func(t *testing.T) {
		assert := assert.New(t)
		eventMap, err := event.ToMap()
		assert.Nil(err)
		assert.Equal(expectedData, eventMap["unstruct_event_com_acme_big_numbers_1"])
		assert.Equal([]any{expectedData}, eventMap["contexts_com_acme_big_numbers_1"])
	})

	t.Run("ToJson", func(t *testing.T) {
		assert := assert.New(t)
		eventJson, err := event.ToJson()
		assert.Nil(err)
		// top, nested and list values, in both the unstruct event and the context
		assert.Equal(6, strings.Count(string(eventJson), largeInteger))
	})

	t.Run("GetSubsetJson", func(t *testing.T) {
		assert := assert.New(t)
		subsetJson, err := event.GetSubsetJson("unstruct_event", "contexts")
		assert.Nil(err)
		assert.Equal(6, strings.Count(string(subsetJson), largeInteger))
	})

	t.Run("GetUnstructEventValue", func(t *testing.T) {
		assert := assert.New(t)
		for _, path := range [][]any{{"top"}, {"nested", "value"}, {"list", 0}} {
			value, err := event.GetUnstructEventValue(path...)
			assert.Nil(err)
			assert.Equal(expectedNumber, value, "path %v", path)
		}
	})

	t.Run("GetContextValue", func(t *testing.T) {
		assert := assert.New(t)
		for _, path := range [][]any{{"top"}, {"nested", "value"}, {"list", 0}} {
			value, err := event.GetContextValue("contexts_com_acme_big_numbers_1", path...)
			assert.Nil(err)
			assert.Equal([]any{expectedNumber}, value, "path %v", path)
		}
	})
}
