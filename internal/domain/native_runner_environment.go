// SPDX-License-Identifier: GPL-3.0-only

package domain

import (
	"fmt"
	"strings"
)

// ValidateNativeRunnerEnvironmentVariable protects process startup controls
// because native launchers receive their configured environment before
// applying sandbox isolation.
func ValidateNativeRunnerEnvironmentVariable(name string) error {
	if err := ValidateProjectCredentialVariable(name); err != nil {
		return err
	}
	key := strings.ToUpper(name)
	switch key {
	case "BASHOPTS", "SHELLOPTS", "PROMPT_COMMAND", "PS4", "GCONV_PATH", "GLIBC_TUNABLES", "LOCPATH", "NLSPATH", "CHARSETALIASDIR":
		return fmt.Errorf("环境变量名 %s 由系统轻量沙箱启动器保留", name)
	}
	for _, prefix := range []string{"BASH_", "DOCKER_", "LIBC_", "MALLOC", "__CF_"} {
		if strings.HasPrefix(key, prefix) {
			return fmt.Errorf("环境变量名 %s 由系统轻量沙箱启动器保留", name)
		}
	}
	return nil
}
