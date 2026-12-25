package twime

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/tonymontanov/go-moex/internal/sbe"
)

// CertificationLine готовит строку журнала для сертификации. Вызывающий
// передаёт фактический кадр и исходную команду либо декодированный ответ.
// Маскируется только Credentials; Account и SecurityGroup остаются как есть.
// Не допускаем подмены значений из сети полями другой команды.
func CertificationLine(f Frame, message Marshaler) (string, error) {
	switch message.(type) {
	case Establish, EstablishmentAck, EstablishmentReject, Terminate, Sequence,
		RetransmitRequest, Retransmission, FloodReject, SessionReject, BusinessMessageReject,
		NewOrderSingle, OrderCancelRequest, OrderReplaceRequest, OrderMassCancelRequest,
		NewOrderSingleResponse, OrderCancelResponse, OrderReplaceResponse, OrderMassCancelResponse,
		ExecutionSingleReport, ExecutionMultilegReport, EmptyBook, SystemEvent, NewOrderIcebergResponse,
		NewOrderIceberg, NewOrderIcebergX, OrderIcebergCancelRequest, OrderIcebergReplaceRequest, OrderMassCancelByBFLimitRequest:
	default:
		return "", errors.New("twime: unsupported certification message")
	}
	encoded := message.Append(nil)
	h, err := sbe.DecodeHeader(encoded)
	if err != nil || h != f.Header || !bytes.Equal(encoded[sbe.HeaderSize:], f.Body) {
		return "", errors.New("twime: certification frame mismatch")
	}
	var line strings.Builder
	fmt.Fprintf(&line, "%s (blockLength=%d, templateId=%d, schemaId=%d, version=%d", TemplateName(h.TemplateID), h.BlockLength, h.TemplateID, h.SchemaID, h.Version)
	fields := reflect.ValueOf(message)
	for i := 0; i < fields.NumField(); i++ {
		field := fields.Field(i)
		name := fields.Type().Field(i).Name
		switch field.Kind() {
		case reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			fmt.Fprintf(&line, ", %s=%d", name, field.Uint())
		case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			fmt.Fprintf(&line, ", %s=%d", name, field.Int())
		case reflect.String:
			if name == "Credentials" {
				fmt.Fprintf(&line, ", %s='<redacted>'", name)
			} else {
				fmt.Fprintf(&line, ", %s='%s'", name, strings.TrimRight(field.String(), "\x00 "))
			}
		default:
			return "", errors.New("twime: unsupported certification field")
		}
	}
	return line.String() + ")", nil
}
