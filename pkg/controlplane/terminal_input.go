package controlplane

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
)

// decodeTerminalInputBody decodes one input batch with the KOSD-C-90 field
// rules: malformed JSON or an unknown field is invalid_request, while a
// missing or mistyped sequence/data or an invalid value is invalid_field.
func decodeTerminalInputBody(r *http.Request) (uint64, []byte, *Error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		return 0, nil, invalid("读取请求体失败")
	}
	if len(body) > maxBodyBytes {
		return 0, nil, invalid("请求体超过 1 MiB")
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return 0, nil, invalid("请求体不能为空")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil || fields == nil {
		return 0, nil, invalid("请求体不是合法的 JSON 对象")
	}
	for key := range fields {
		if key != "sequence" && key != "data" {
			return 0, nil, invalid("请求体包含未定义字段")
		}
	}
	sequenceRaw, ok := fields["sequence"]
	if !ok {
		return 0, nil, invalidField("缺少输入序号")
	}
	dataRaw, ok := fields["data"]
	if !ok {
		return 0, nil, invalidField("缺少输入数据")
	}
	sequence, failure := terminalInputSequence(sequenceRaw)
	if failure != nil {
		return 0, nil, failure
	}
	var encoded string
	if err := json.Unmarshal(dataRaw, &encoded); err != nil {
		return 0, nil, invalidField("输入数据必须是标准 base64 字符串")
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(data) == 0 {
		return 0, nil, invalidField("输入批次必须是 base64 编码的非空字节")
	}
	if len(data) > maximumTerminalInputBytes {
		return 0, nil, invalidField("输入批次超过 64 KiB")
	}
	return sequence, data, nil
}

// terminalInputSequence accepts only a JSON integer literal; decimals,
// exponents, strings and values above uint64 are invalid_field (KOSD-C-90).
func terminalInputSequence(raw json.RawMessage) (uint64, *Error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return 0, invalidField("输入序号必须是正整数")
	}
	number, ok := value.(json.Number)
	if !ok {
		return 0, invalidField("输入序号必须是正整数")
	}
	sequence, err := strconv.ParseUint(number.String(), 10, 64)
	if err != nil || sequence == 0 {
		return 0, invalidField("输入序号必须从 1 开始")
	}
	return sequence, nil
}
