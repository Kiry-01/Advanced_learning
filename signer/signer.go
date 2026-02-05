package main

import (
	"sort"
	"strconv"
	"strings"
	"sync"
)

func ExecutePipeline(jobs ...job) {
	wg := &sync.WaitGroup{}
	in := make(chan interface{})

	for _, jobFunc := range jobs {

		out := make(chan interface{})
		wg.Add(1)
		go func(jobFunc job, in, out chan interface{}) {
			defer wg.Done()
			defer close(out)
			jobFunc(in, out)
		}(jobFunc, in, out)

		in = out
	}

	wg.Wait()
}

func SingleHash(in, out chan interface{}) {
	wg := &sync.WaitGroup{}
	mu := &sync.Mutex{}

	for data := range in {
		wg.Add(1)

		go func(data interface{}) {
			defer wg.Done()

			value := strconv.Itoa(data.(int))

			mu.Lock()
			md5Hash := DataSignerMd5(value)
			mu.Unlock()

			crc32Chan := make(chan string)
			crc32md5Chan := make(chan string)

			go func() {
				crc32Chan <- DataSignerCrc32(value)
			}()

			go func() {
				crc32md5Chan <- DataSignerCrc32(md5Hash)
			}()

			crc32Hash := <-crc32Chan
			crc32md5Hash := <-crc32md5Chan

			result := crc32Hash + "~" + crc32md5Hash
			out <- result
		}(data)
	}

	wg.Wait()
}

func MultiHash(in, out chan interface{}) {
	wg := &sync.WaitGroup{}

	for data := range in {
		wg.Add(1)

		go func(data interface{}) {
			defer wg.Done()

			value := data.(string)
			results := make([]string, 6)
			innerWg := &sync.WaitGroup{}
			mu := &sync.Mutex{}

			for th := 0; th < 6; th++ {
				innerWg.Add(1)

				go func(k int) {
					defer innerWg.Done()

					thStr := strconv.Itoa(k)
					hash := DataSignerCrc32(thStr + value)

					mu.Lock()
					results[k] = hash
					mu.Unlock()
				}(th)
			}

			innerWg.Wait()

			result := ""
			for i := 0; i < 6; i++ {
				result += results[i]
			}

			out <- result
		}(data)
	}

	wg.Wait()
}

func CombineResults(in, out chan interface{}) {
	var results []string
	for data := range in {
		results = append(results, data.(string))
	}
	sort.Strings(results)
	result := strings.Join(results, "_")
	out <- result
}
