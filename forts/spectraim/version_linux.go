//go:build amd64 && cgo && spectraim

// Package spectraim связывает сценарии расчёта обеспечения с Linux API MOEX.
package spectraim

/*
#cgo CXXFLAGS: -std=c++17
#include <stdint.h>
const char *im_version(void);
*/
import "C"

// Version не открывает соединений, не вызывает InitSpectraIM и не требует логина.
func Version() string { return C.GoString(C.im_version()) }
