//go:build windows

package transport

import "tinygo.org/x/bluetooth"

const bleManufacturerCompanyID = 0xffff

func configureBLEAdvertisement(advertisement *bluetooth.Advertisement, name string) error {
	return advertisement.Configure(bluetooth.AdvertisementOptions{
		ManufacturerData: []bluetooth.ManufacturerDataElement{{
			CompanyID: bleManufacturerCompanyID,
			Data:      append([]byte("BLTK"), []byte(name)...),
		}},
	})
}

func isBlueTalkAdvertisement(result bluetooth.ScanResult) bool {
	for _, data := range result.ManufacturerData() {
		if data.CompanyID == bleManufacturerCompanyID && len(data.Data) >= 4 &&
			string(data.Data[:4]) == "BLTK" {
			return true
		}
	}
	return false
}

func blueTalkAdvertisementName(result bluetooth.ScanResult) string {
	for _, data := range result.ManufacturerData() {
		if data.CompanyID == bleManufacturerCompanyID && len(data.Data) >= 4 &&
			string(data.Data[:4]) == "BLTK" {
			return string(data.Data[4:])
		}
	}
	return ""
}
