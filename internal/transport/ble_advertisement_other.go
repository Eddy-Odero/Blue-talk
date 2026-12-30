//go:build !linux && !windows

package transport

import (
	"errors"

	"tinygo.org/x/bluetooth"
)

func configureBLEAdvertisement(*bluetooth.Advertisement, string) error {
	return errors.New("BLE transport is supported only on Windows and Linux")
}

func isBlueTalkAdvertisement(bluetooth.ScanResult) bool {
	return false
}

func blueTalkAdvertisementName(bluetooth.ScanResult) string {
	return ""
}
