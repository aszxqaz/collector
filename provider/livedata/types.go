package livedata

type response struct {
	Data struct {
		Values struct {
			Nodes []node `json:"nodes"`
		} `json:"allStreamValuesGenerics"`
	} `json:"data"`
}

type node struct {
	Value     string `json:"valueNumeric"`
	Timestamp string `json:"validAfterTs"`
}
