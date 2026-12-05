package dapper

import "math/rand/v2"

type Sampler interface {
	ShouldSample() bool
}

type UniformSampler struct {
	everyN int
}

func NewUniformSampler(everyN int) *UniformSampler {
	return &UniformSampler{everyN: everyN}
}

func (s *UniformSampler) ShouldSample() bool {
	if s == nil || s.everyN <= 0 {
		return false
	}
	if s.everyN == 1 {
		return true
	}
	return rand.IntN(s.everyN) == 0
}
