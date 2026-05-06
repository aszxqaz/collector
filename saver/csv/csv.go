package csv

import (
	"chainlink_collector/provider"
	"chainlink_collector/saver"
	"encoding/csv"
	"fmt"
	"os"
	"path"
	"strconv"
)

type Config struct {
	Dir    string
	Prefix string
}

type csvSaver struct {
	c Config
}

func New(c Config) saver.Saver {
	return &csvSaver{c}
}

func (s csvSaver) Save(ID int64, tickers []provider.Ticker) error {
	err := os.MkdirAll(s.c.Dir, 0755)
	if err != nil {
		return err
	}

	path := path.Join(s.c.Dir, s.getFileName(ID))
	file, err := os.Create(path)
	if err != nil {
		return err
	}

	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	for _, ticker := range tickers {
		record := []string{
			strconv.FormatInt(ticker.UnixTimestamp, 10),
			strconv.FormatFloat(ticker.Price, 'f', -1, 64),
		}
		if err := writer.Write(record); err != nil {
			return err
		}
	}

	return nil
}

func (s *csvSaver) getFileName(ID int64) string {
	filename := "batch"
	if s.c.Prefix != "" {
		filename += "-" + s.c.Prefix
	}
	filename = fmt.Sprintf("%s-%d.csv", filename, ID)
	return filename
}

func (s *csvSaver) Load(ID int64) ([]provider.Ticker, error) {
	path := path.Join(s.c.Dir, s.getFileName(ID))
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, err
	}

	tickers := make([]provider.Ticker, 0, len(records))

	for i, record := range records {
		ts, err := strconv.ParseInt(record[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid timestamp at line %d: %w", i+1, err)
		}

		price, err := strconv.ParseFloat(record[1], 64)
		if err != nil {
			return nil, fmt.Errorf("invalid price at line %d: %w", i+1, err)
		}

		tickers = append(tickers, provider.Ticker{
			UnixTimestamp: ts,
			Price:         price,
		})
	}

	return tickers, nil
}
