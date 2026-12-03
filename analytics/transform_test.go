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
	"fmt"
	"math/rand"
	"strings"
	"testing"

	jsoniter "github.com/json-iterator/go"
	"github.com/stretchr/testify/assert"
)

func TestParseTime(t *testing.T) {
	assert := assert.New(t)

	// correct value
	tstamp, err := parseTime("tstampKey", "2013-11-26 00:03:57.885")

	assert.Nil(err)
	assert.Equal([]KeyVal{{"tstampKey", tstampValue}}, tstamp)

	// incorrect format
	notTstamp, err := parseTime("tstampKey", "not a tstamp")

	assert.NotNil(err)
	assert.Nil(notTstamp)

	// empty input
	emptyInput, err := parseTime("tstampKey", "")

	assert.Nil(emptyInput)
	assert.NotNil(err)
}

func BenchmarkParseTime(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		parseTime("tstampKey", "2021-04-07 12:01:01.999")
	}
}

func TestParseString(t *testing.T) {
	assert := assert.New(t)

	// correct value
	parsedString, err := parseString("stringKey", "stringValue")

	assert.Nil(err)
	assert.Equal([]KeyVal{{"stringKey", "stringValue"}}, parsedString)

	// Zero value
	zeroValue, err2 := parseString("stringKey", "")

	assert.NotNil(err2)
	assert.Nil(zeroValue)
}

func BenchmarkParseString(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		parseString("stringKey", "stringValue")
	}
}

func TestParseInt(t *testing.T) {
	assert := assert.New(t)

	// correct value
	parsedInt, err := parseInt("intKey", "123")

	assert.Nil(err)
	assert.Equal([]KeyVal{{"intKey", 123}}, parsedInt)

	// Incorrect format
	notInt, err := parseInt("intKey", "notAnInt")

	assert.NotNil(err)
	assert.Nil(notInt)

	// zero value
	zeroValue, err := parseInt("intKey", "")

	assert.NotNil(err)
	assert.Nil(zeroValue)
}

func BenchmarkParseInt(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		parseInt("intKey", "123")
	}
}

func TestParseBool(t *testing.T) {
	assert := assert.New(t)

	// correct value
	parsedBool, err := parseBool("boolKey", "1")

	assert.Nil(err)
	assert.Equal([]KeyVal{{"boolKey", true}}, parsedBool)

	// incorrect format
	notBool, err := parseBool("boolKey", "notABool")

	assert.NotNil(err)
	assert.Nil(notBool)

	// zero value
	zeroValue, err := parseBool("boolKey", "")

	assert.NotNil(err)
	assert.Nil(zeroValue)
}

func BenchmarkParseBool(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		parseBool("boolKey", "1")
	}
}

func TestParseDouble(t *testing.T) {
	assert := assert.New(t)

	// correct value
	parsedDouble, err := parseDouble("doubleKey", "1.23")
	assert.Nil(err)
	assert.Equal([]KeyVal{{"doubleKey", 1.23}}, parsedDouble)

	// incorrect format
	notDouble, err := parseDouble("doubleKey", "notADouble")
	assert.Nil(notDouble)
	assert.NotNil(err)

	// zero value
	zeroValue, err := parseDouble("doubleKey", "")
	assert.NotNil(err)
	assert.Nil(zeroValue)
}

func BenchmarkParseDouble(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		parseDouble("doubleKey", "1234.234567")
	}
}

// parseContexts and parseUnstruct tests covered in shred_test.go.

func TestParseEvent(t *testing.T) {
	assert := assert.New(t)

	// correct values
	parsedEvent, err := ParseEvent(tsvEvent)
	assert.Nil(err)
	assert.Equal(fullEvent, parsedEvent)

	// incorrect input
	brokenTsvString, err := ParseEvent("\t\t\t")
	assert.NotNil(err)
	assert.Nil(brokenTsvString)
}

func BenchmarkParseEvent(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ParseEvent(tsvEvent)
	}
}

func TestMapifyGoodEvent(t *testing.T) {
	assert := assert.New(t)

	// correct value with geo
	mapifiedEventWithGeo, err := fullEvent.mapifyGoodEvent(enrichedEventFieldTypes, true)
	assert.Nil(err)
	assert.Equal(eventMapWithGeo, mapifiedEventWithGeo)

	// correct value without geo
	mapifiedEventWithoutGeo, err := fullEvent.mapifyGoodEvent(enrichedEventFieldTypes, false)
	assert.Nil(err)
	assert.Equal(eventMapWithoutGeo, mapifiedEventWithoutGeo)

	// incorrect input length
	failedMapify, err := ParsedEvent([]string{"one", "two"}).mapifyGoodEvent(enrichedEventFieldTypes, true)
	assert.NotNil(err)
	assert.Nil(failedMapify)
}

func BenchmarkMapifyGoodEvent(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fullEvent.mapifyGoodEvent(enrichedEventFieldTypes, true)
	}
}

func TestToJson(t *testing.T) {
	assert := assert.New(t)

	jsonifiedEvent, err := fullEvent.ToJson()
	assert.Nil(err)

	jsonifiedEventOrdered, _ := orderJson(jsonifiedEvent)

	assert.Equal(eventMapWithoutGeoJSON, jsonifiedEventOrdered)

	// incorrect input
	failedJsonify, err := ParsedEvent([]string{"one", "two"}).ToJson()
	assert.NotNil(err)
	assert.Nil(failedJsonify)
}

func BenchmarkToJson(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.ToJson()
	}
}

// orderJson uses the jsoniter library to remarshal a []byte, resulting in a sorted JSON
func orderJson(bytes []byte) ([]byte, error) {
	var ifce any
	j := jsoniter.Config{SortMapKeys: true}.Froze()
	err := j.Unmarshal(bytes, &ifce)
	if err != nil {
		return []byte{}, err
	}
	output, err := j.Marshal(ifce)
	if err != nil {
		return []byte{}, err
	}
	return output, nil
}

func TestToJsonWithGeo(t *testing.T) {
	assert := assert.New(t)

	jsonifiedEvent, err := fullEvent.ToJsonWithGeo()
	assert.Nil(err)

	jsonifiedEventOrdered, _ := orderJson(jsonifiedEvent)

	assert.Equal(eventMapWithGeoJSON, jsonifiedEventOrdered)

	// incorrect input
	failedJsonify, err := ParsedEvent([]string{"one", "two"}).ToJsonWithGeo()
	assert.NotNil(err)
	assert.Nil(failedJsonify)
}

func BenchmarkToJsonWithGeo(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.ToJsonWithGeo()
	}
}

func TestToMap(t *testing.T) {
	assert := assert.New(t)

	// correct value
	mapifiedEvent, err := fullEvent.ToMap()
	assert.Nil(err)
	assert.Equal(eventMapWithoutGeo, mapifiedEvent)

	// incorrect input
	failedMapify, err := ParsedEvent([]string{"one", "two"}).ToMap()
	assert.NotNil(err)
	assert.Nil(failedMapify)
}

func BenchmarkToMap(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.ToMap()
	}
}

func TestToMapWithGeo(t *testing.T) {
	assert := assert.New(t)

	// correct value
	mapifiedEvent, err := fullEvent.ToMapWithGeo()
	assert.Nil(err)
	assert.Equal(eventMapWithGeo, mapifiedEvent)

	// incorrect input
	failedMapify, err := ParsedEvent([]string{"one", "two"}).ToMapWithGeo()
	assert.NotNil(err)
	assert.Nil(failedMapify)
}

func BenchmarkToMapWithGeo(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.ToMapWithGeo()
	}
}

func TestGetValue(t *testing.T) {
	assert := assert.New(t)

	// correct value simple field
	appId, err := fullEvent.GetValue("app_id")
	assert.Nil(err)
	assert.Equal("<>angry-birds", appId)

	// correct value unstruct field
	unstructValue, err := fullEvent.GetValue("unstruct_event")
	assert.Nil(err)
	assert.Equal(unstructMap, unstructValue)

	// correct value contexts
	contextsValue, err := fullEvent.GetValue("contexts")
	assert.Nil(err)
	assert.Equal(multipleContextsMap, contextsValue)

	// incorrect field name
	failureValue, err := fullEvent.GetValue("not_a_field")
	assert.Nil(failureValue)
	assert.NotNil(err)

	// empty value
	emptyValue, err := fullEvent.GetValue("ti_name")
	assert.Nil(emptyValue)
	assert.NotNil(err)
}

func TestGetUnstructEventValue(t *testing.T) {
	assert := assert.New(t)

	// correct value unstruct field
	unstructValue, err := fullEvent.GetUnstructEventValue(`elementClasses`, 0)
	assert.Nil(err)
	assert.Equal(`foreground`, unstructValue)

	unstructValue, err = fullEvent.GetUnstructEventValue(`elementClassesBoo`, 0)
	assert.Nil(err)
	assert.Nil(unstructValue)

	unstructValue, err = fullEvent.GetUnstructEventValue(`elementId`)
	assert.Nil(err)
	assert.Equal(`exampleLink`, unstructValue)

	unstructValue, err = fullEvent.GetUnstructEventValue(`unicodeTest`)
	assert.Nil(err)
	assert.Equal(`<>angry_birds`, unstructValue)
}

func eventWithUnstruct(unstructEvent string) ParsedEvent {
	event := make(ParsedEvent, len(fullEvent))
	copy(event, fullEvent)
	event[indexMap["unstruct_event"]] = unstructEvent
	return event
}

func TestGetUnstructEventValueNotFound(t *testing.T) {
	testCases := []struct {
		name  string
		event ParsedEvent
		path  []any
	}{
		{name: "missing key", event: fullEvent, path: []any{`nope`}},
		{name: "missing nested key", event: fullEvent, path: []any{`elementClasses`, `nope`}},
		{name: "index out of range", event: fullEvent, path: []any{`elementClasses`, 5}},
		{name: "empty unstruct_event field", event: eventWithUnstruct(``), path: []any{`elementId`}},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			value, err := testCase.event.GetUnstructEventValue(testCase.path...)
			assert.Nil(t, err)
			assert.Nil(t, value)
		})
	}
}

func TestGetUnstructEventValueNull(t *testing.T) {
	event := eventWithUnstruct(`{"schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0","data":{"schema":"iglu:com.acme/test/jsonschema/1-0-0","data":{"nullField":null}}}`)

	value, err := event.GetUnstructEventValue(`nullField`)
	assert.Nil(t, err)
	assert.Nil(t, value)
}

func TestGetUnstructEventValueMalformed(t *testing.T) {
	event := eventWithUnstruct(`{"schema":"iglu:com.snowplowanalytics.snowplow/unstruct_event/jsonschema/1-0-0","data":{"schema":"iglu:com.acme/test/jsonschema/1-0-0","data":{"elementId":`)

	value, err := event.GetUnstructEventValue(`elementId`)
	assert.NotNil(t, err)
	assert.Nil(t, value)
}

func TestGetContextValue(t *testing.T) {
	assert := assert.New(t)

	// correct value contexts
	contextsValue, err := fullEvent.GetContextValue(`contexts_org_schema_web_page_1`, "breadcrumb", 0)
	assert.Nil(err)
	assert.Equal(contextsArray, contextsValue)

	// correct value contexts
	contextsValue, err = fullEvent.GetContextValue(`contexts_org_schema_web_page_1`)
	assert.Nil(err)
	assert.Equal(wholeContextMap, contextsValue)

	// correct value contexts
	contextsValue, err = fullEvent.GetContextValue(`contexts_org_schema_web_page_1`, "breadcrumb", 3)
	assert.Nil(err)
	assert.Equal([]any(nil), contextsValue)
}

func BenchmarkGetValue(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.GetValue("app_id")
		fullEvent.GetValue("contexts")
		fullEvent.GetValue("unstruct_event") // Calling it three times to ensure benchmark includes both simple and complex data
	}
}

func TestGetSubsetMap(t *testing.T) {
	assert := assert.New(t)

	// correct values
	subsetMapValue, err := fullEvent.GetSubsetMap([]string{"app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "unstruct_event", "contexts", "derived_contexts"}...)
	assert.Equal(subsetMap, subsetMapValue)
	assert.Nil(err)

	// correct values passing multiple string args
	subsetMapValue2, err := fullEvent.GetSubsetMap("app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "unstruct_event", "contexts", "derived_contexts")
	assert.Equal(subsetMap, subsetMapValue2)
	assert.Nil(err)

	// incorrect field name
	failureMap, err := fullEvent.GetSubsetMap([]string{"not_a_field", "app_id", "br_features_flash", "br_features_pdf", "collector_tstamp"}...)
	assert.Nil(failureMap)
	assert.NotNil(err)

	// empty value
	emptyValue, err := fullEvent.GetSubsetMap("ti_name")
	assert.Equal(make(map[string]any), emptyValue)
	assert.Nil(err)
}

func BenchmarkGetSubsetMap(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.GetSubsetMap([]string{"app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "contexts", "unstruct_event"}...)
	}
}

func TestGetSubsetJSON(t *testing.T) {
	assert := assert.New(t)

	// correct value
	subsetJsonValue, err := fullEvent.GetSubsetJson([]string{"app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "unstruct_event", "contexts", "derived_contexts"}...)

	subsetJsonOrdered, _ := orderJson(subsetJson)
	subsetJsonValueOrdered, _ := orderJson(subsetJsonValue)

	assert.Equal(subsetJsonOrdered, subsetJsonValueOrdered)
	assert.Nil(err)

	// correct values passing multiple string args
	subsetJsonValue2, err := fullEvent.GetSubsetJson("app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "unstruct_event", "contexts", "derived_contexts")

	subsetJsonValue2Ordered, _ := orderJson(subsetJsonValue2)

	assert.Equal(subsetJsonOrdered, subsetJsonValue2Ordered)
	assert.Nil(err)

	// incorrect field name
	failureJson, err := fullEvent.GetSubsetJson([]string{"not_a_field", "app_id", "br_features_flash", "br_features_pdf", "collector_tstamp"}...)
	assert.Nil(failureJson)
	assert.NotNil(err)

	// empty value
	emptyJson, _ := jsoniter.Marshal(make(map[string]any))
	emptyValue, err := fullEvent.GetSubsetJson("ti_name")
	assert.Equal(emptyJson, emptyValue)
	assert.Nil(err)
}

func BenchmarkGetSubsetJson(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		fullEvent.GetSubsetJson([]string{"app_id", "br_features_flash", "br_features_pdf", "collector_tstamp", "contexts", "unstruct_event"}...)
	}
}

func BenchmarkGetSubsetMapAllocs(b *testing.B) {
	b.ReportAllocs()
	fields := []string{"platform", "event", "contexts", "unstruct_event"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fullEvent.GetSubsetMap(fields...)
	}
}

func BenchmarkToJsonParallel(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			fullEvent.ToJson()
		}
	})
}

func BenchmarkToMapParallel(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			fullEvent.ToMap()
		}
	})
}

func BenchmarkMapifyGoodEventParallel(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			fullEvent.mapifyGoodEvent(enrichedEventFieldTypes, true)
		}
	})
}

func BenchmarkToMapParallelRichContexts(b *testing.B) {
	// Pool of 100 context schemas
	contextPool := make([]string, 100)
	for i := 0; i < 100; i++ {
		contextPool[i] = fmt.Sprintf(
			`{"schema":"iglu:com.test.vendor_%d/EventContext/jsonschema/1-0-0","data":{"field1":%d,"field2":"value_%d"}}`,
			i, i, i)
	}

	// Pre-build 1000 events, each with 10 random contexts from the pool
	const numEvents = 1000
	rng := rand.New(rand.NewSource(42))
	ctxIdx := indexMap["contexts"]
	events := make([]ParsedEvent, numEvents)
	for e := 0; e < numEvents; e++ {
		perm := rng.Perm(100)[:10]
		entries := make([]string, 10)
		for j, p := range perm {
			entries[j] = contextPool[p]
		}
		ctxJSON := `{"schema":"iglu:com.snowplowanalytics.snowplow/contexts/jsonschema/1-0-0","data":[` +
			strings.Join(entries, ",") + `]}`

		ev := make(ParsedEvent, len(fullEvent))
		copy(ev, fullEvent)
		ev[ctxIdx] = ctxJSON
		events[e] = ev
	}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			events[i%numEvents].ToMap()
			i++
		}
	})
}
