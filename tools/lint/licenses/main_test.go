package main

import (
	"strings"
	"testing"
)

func TestClassifyLicense(t *testing.T) {
	tests := []struct {
		name    string
		text    string
		want    string
		wantErr string
	}{
		{
			name: "apache 2.0",
			text: "Apache License\nVersion 2.0, January 2004",
			want: "Apache-2.0",
		},
		{
			name: "mit",
			text: "MIT License\nPermission is hereby granted, free of charge, to any person obtaining a copy of this software without restriction.",
			want: "MIT",
		},
		{
			name: "bsd 3 clause",
			text: "Redistribution and use in source and binary forms, with or without modification... Neither the name of the copyright holder may be used to endorse or promote products.",
			want: "BSD-3-Clause",
		},
		{
			name: "bsd 2 clause",
			text: "Redistribution and use in source and binary forms, with or without modification, are permitted provided that the following conditions are met.",
			want: "BSD-2-Clause",
		},
		{
			name: "isc",
			text: "ISC License\nPermission to use, copy, modify, and/or distribute this software for any purpose.",
			want: "ISC",
		},
		{
			name:    "agpl rejected",
			text:    "GNU AFFERO GENERAL PUBLIC LICENSE\nVersion 3, 19 November 2007",
			wantErr: "AGPL",
		},
		{
			name:    "gpl rejected",
			text:    "GNU GENERAL PUBLIC LICENSE\nVersion 3",
			wantErr: "GPL",
		},
		{
			name:    "bsl rejected",
			text:    "Business Source License 1.1",
			wantErr: "BSL",
		},
		{
			name:    "sspl rejected",
			text:    "Server Side Public License, v 1",
			wantErr: "SSPL",
		},
		{
			name: "unknown",
			text: "Proprietary internal license text",
			want: "",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := classifyLicense(tc.text)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("classifyLicense() error = nil, want error containing %q", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("classifyLicense() error = %q, want substring %q", err.Error(), tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("classifyLicense() unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("classifyLicense() = %q, want %q", got, tc.want)
			}
		})
	}
}
