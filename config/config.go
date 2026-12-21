// Copyright © 2022 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package config

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/topo/topoproto"
)

const (
	// KeyAddress is a config name for an address.
	KeyAddress = "address"
	// KeyUsername is a config name for an username.
	KeyUsername = "username"
	// KeyPassword is a config name for an password.
	KeyPassword = "password"
)

// ErrUnknownTabletType occurs when a provided tablet type is not valid.
var ErrUnknownTabletType = errors.New("unknown tablet type")

// defaultTabletType is a default Vitess tablet type.
var defaultTabletType = strings.ToLower(topodata.TabletType_name[int32(topodata.TabletType_PRIMARY)])

// Config contains configurable values
// shared between source and destination Vitess connector.
type Config struct {
	// Address is an address pointed to a VTGate instance.
	Address string `json:"address" validate:"required"`
	// Table is a name of the table that the connector should write to or read from.
	// Max length is 64, see Identifier Length Limits
	// https://dev.mysql.com/doc/refman/8.0/en/identifier-length.html
	Table string `json:"table" validate:"required"`
	// Keyspace specifies a VTGate keyspace.
	Keyspace string `json:"keyspace" validate:"required"`
	// Username is a username of a VTGate user.
	Username string `json:"username"`
	// Password is a password of a VTGate user.
	Password string `json:"password"`
	// TabletType is the VTGate tablet type to use, case-insensitive ("master"
	// is read as "primary"). The source's snapshot needs primary.
	TabletType string `json:"tabletType" default:"primary"`
	// MaxRetries is the number of reconnect retries the connector will make before giving up if a connection goes down.
	MaxRetries int `json:"maxRetries" default:"3"`
	// RetryTimeout is the time period that will be waited between retries.
	RetryTimeout time.Duration `json:"retryTimeout" default:"1s"`
}

func (c *Config) Validate() error {
	if !validateAddress(c.Address) {
		return fmt.Errorf("%s value must be in the form hostname:port", KeyAddress)
	}

	if len(c.Table) > 64 {
		return fmt.Errorf("table value must be less than or equal to 64")
	}

	if c.Username != "" && c.Password == "" {
		return fmt.Errorf("%q value is required if %q is provided", KeyPassword, KeyUsername)
	}

	if c.Password != "" && c.Username == "" {
		return fmt.Errorf("%q value is required if %q is provided", KeyUsername, KeyPassword)
	}

	tabletType, ok := NormalizeTabletType(c.TabletType)
	if !ok {
		return ErrUnknownTabletType
	}
	c.TabletType = tabletType

	if c.RetryTimeout < 0 {
		return fmt.Errorf("RetryTimeout config value should be positive, got %s", c.RetryTimeout)
	}

	return nil
}

// ValidAddress reports whether addr is in the form hostname:port.
func ValidAddress(addr string) bool { return validateAddress(addr) }

// NormalizeTabletType returns the canonical lower-case name of the tablet type
// (primary when tabletType is empty), and false if it is not a known type.
// Aliases go through the Vitess enum: "master" is "primary".
func NormalizeTabletType(tabletType string) (string, bool) {
	if tabletType == "" {
		return defaultTabletType, true
	}

	parsed, err := topoproto.ParseTabletType(tabletType)
	if err != nil || parsed == topodata.TabletType_UNKNOWN {
		return "", false
	}

	return strings.ToLower(topodata.TabletType_name[int32(parsed)]), true
}

// validateAddress accepts host:port where host is any non-empty host name,
// IPv4 address or bracketed IPv6 literal (what net.Dial accepts) and port is
// 1 to 65535.
func validateAddress(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return false
	}

	n, err := strconv.Atoi(port)

	return err == nil && n >= 1 && n <= 65535
}
