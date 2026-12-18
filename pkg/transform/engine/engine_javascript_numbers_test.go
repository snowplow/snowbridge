/**
 * Copyright (c) 2020-present Snowplow Analytics Ltd.
 * All rights reserved.
 *
 * This software is made available by Snowplow Analytics, Ltd.,
 * under the terms of the Snowplow Limited Use License Agreement, Version 1.1
 * located at https://docs.snowplow.io/limited-use-license-1.1
 * BY INSTALLING, DOWNLOADING, ACCESSING, USING OR DISTRIBUTING ANY PORTION
 * OF THE SOFTWARE, YOU AGREE TO THE TERMS OF SUCH LICENSE AGREEMENT.
 */

package engine

import (
	stdjson "encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/snowplow/snowbridge/v6/pkg/models"
	"github.com/snowplow/snowbridge/v6/pkg/transform"
)

func TestConvertJSONNumbers(t *testing.T) {
	assert := assert.New(t)

	input := map[string]any{
		"big":    stdjson.Number("3557484594999590728"),
		"int":    stdjson.Number("5"),
		"float":  stdjson.Number("1.5"),
		"str":    "5",
		"bool":   true,
		"nil":    nil,
		"f64":    float64(2),
		"nested": map[string]any{"n": stdjson.Number("7"), "s": "x"},
		"array":  []any{stdjson.Number("1"), "a", []any{stdjson.Number("2.5")}, map[string]any{"n": stdjson.Number("3")}},
	}

	convertJSONNumbers(input)

	assert.Equal(map[string]any{
		"big":    float64(3557484594999590728),
		"int":    float64(5),
		"float":  float64(1.5),
		"str":    "5",
		"bool":   true,
		"nil":    nil,
		"f64":    float64(2),
		"nested": map[string]any{"n": float64(7), "s": "x"},
		"array":  []any{float64(1), "a", []any{float64(2.5)}, map[string]any{"n": float64(3)}},
	}, input)
}

func TestJSEngine_SpMode_LargeInteger(t *testing.T) {
	assert := assert.New(t)

	src := `
function main(input) {
    var d = input.Data;
    var u = d.unstruct_event_com_snowplowanalytics_snowplow_add_to_cart_1;
    var c = d.contexts_com_acme_big_ids_1[0];
    return {
        Data: {
            unstructIdType: typeof u.id,
            contextIdType: typeof c.id,
            unstructId: u.id,
            contextId: c.id,
            quantityType: typeof u.quantity,
            quantityIsFive: u.quantity === 5,
            unitPriceType: typeof u.unitPrice,
            unitPriceIsOnePointFive: u.unitPrice === 1.5,
            countType: typeof c.count,
            countIsFive: c.count === 5,
            ratioType: typeof c.ratio,
            ratioIsOnePointFive: c.ratio === 1.5,
            sum: u.quantity + u.unitPrice + c.count + c.ratio
        }
    };
}
`
	jsEngine, err := NewJSEngine(&JSEngineConfig{RunTimeout: 5, SpMode: true}, src)
	if err != nil {
		t.Fatalf("function NewJSEngine failed with error: %q", err.Error())
	}

	s, f, e, _ := jsEngine.MakeFunction("main")(&models.Message{
		Data:         transform.SnowplowTsvLargeInt,
		PartitionKey: "some-key",
	}, nil)

	assert.Nil(f)
	assert.Nil(e)
	if !assert.NotNil(s) {
		return
	}
	// JS numbers are doubles, so the large integer is rounded, as before the SDK change
	assert.JSONEq(`{
		"unstructIdType": "number",
		"contextIdType": "number",
		"unstructId": 3557484594999591000,
		"contextId": 3557484594999591000,
		"quantityType": "number",
		"quantityIsFive": true,
		"unitPriceType": "number",
		"unitPriceIsOnePointFive": true,
		"countType": "number",
		"countIsFive": true,
		"ratioType": "number",
		"ratioIsOnePointFive": true,
		"sum": 13
	}`, string(s.Data))
}
