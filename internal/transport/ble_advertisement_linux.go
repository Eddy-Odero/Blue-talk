//go:build linux

package transport

import "tinygo.org/x/bluetooth"

func configureBLEAdvertisement(advertisement *bluetooth.Advertisement, name string) error {
	return advertisement.Configure(bluetooth.AdvertisementOptions{
		LocalName:    name,
		ServiceUUIDs: []bluetooth.UUID{blueTalkServiceUUID},
	})
}

func isBlueTalkAdvertisement(result bluetooth.ScanResult) bool {
	return result.HasServiceUUID(blueTalkServiceUUID)
}

func blueTalkAdvertisementName(result bluetooth.ScanResult) string {
	return result.LocalName()
}
