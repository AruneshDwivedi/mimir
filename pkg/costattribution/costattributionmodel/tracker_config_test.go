// SPDX-License-Identifier: AGPL-3.0-only

package costattributionmodel

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTrackerConfigs_Validate(t *testing.T) {
	tests := []struct {
		name      string
		configs   TrackerConfigs
		expectErr string
	}{
		{
			name:      "empty configs",
			configs:   TrackerConfigs{},
			expectErr: "",
		},
		{
			name: "valid config",
			configs: TrackerConfigs{
				"my-tracker": {
					Labels: Labels{{Input: "team"}},
				},
			},
			expectErr: "",
		},
		{
			name: "empty tracker name",
			configs: TrackerConfigs{
				"": {
					Labels: Labels{{Input: "team"}},
				},
			},
			expectErr: "cost attribution tracker name must not be empty",
		},
		{
			name: "reserved tracker name",
			configs: TrackerConfigs{
				ReservedTrackerName: {
					Labels: Labels{{Input: "team"}},
				},
			},
			expectErr: `cost attribution tracker name "cost-attribution" is reserved for the legacy configuration`,
		},
		{
			name: "invalid tracker name",
			configs: TrackerConfigs{
				"invalid\xffname": {
					Labels: Labels{{Input: "team"}},
				},
			},
			expectErr: `invalid cost attribution tracker name:`,
		},
		{
			name: "empty labels",
			configs: TrackerConfigs{
				"my-tracker": {
					Labels: Labels{},
				},
			},
			expectErr: `cost attribution tracker "my-tracker" must have at least one label`,
		},
		{
			name: "invalid label",
			configs: TrackerConfigs{
				"my-tracker": {
					Labels: Labels{{Input: ""}},
				},
			},
			expectErr: `cost attribution tracker "my-tracker": cost attribution input label must not be empty`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.configs.Validate()
			if tc.expectErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.expectErr)
			}
		})
	}
}
