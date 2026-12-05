package dapper

type Sampler interface {
	ShouldSample() bool
}

type UniformSampler struct {
	everyN int
}

func NewUniformSampler(everyN int) *UniformSampler {
	return &UniformSampler{everyN: everyN}
}
