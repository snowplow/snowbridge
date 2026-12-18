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

package iglu

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNewSelfDescribingData(t *testing.T) {
	assert := assert.New(t)

	sdd := NewSelfDescribingData(
		"iglu:com.acme/test/jsonschema/1-0-0",
		map[string]any{
			"hello": "world",
			"foo":   10,
			"yes":   true,
		},
	)

	assert.NotNil(sdd)
	assert.Equal("iglu:com.acme/test/jsonschema/1-0-0", sdd.Get()["schema"])

	sddString, err := sdd.String()
	assert.Nil(err)
	assert.NotNil(sddString)
}

func TestNewSelfDescribingData_InvalidData(t *testing.T) {
	assert := assert.New(t)

	sdd := NewSelfDescribingData(
		"iglu:com.acme/test/jsonschema/1-0-0",
		map[bool]string{true: "pv"},
	)

	assert.NotNil(sdd)
	assert.Equal("iglu:com.acme/test/jsonschema/1-0-0", sdd.Get()["schema"])

	sddString, err := sdd.String()
	assert.NotNil(err)
	if err != nil {
		assert.Equal("json: unsupported value: jsontext: object member name must be a string within \"/data\" after offset 10", err.Error())
	}
	assert.Equal("", sddString)
}
