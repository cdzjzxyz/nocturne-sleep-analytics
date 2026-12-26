import request from './request'

export const getScreen3Overview = (filters = {}) =>
  request.get('/screen3/overview', {
    params: {
      gender: filters.gender || 'all',
      ageGroup: filters.ageGroup || 'all',
      bmiGroup: filters.bmiGroup || 'all'
    }
  })

export const getSnoreApneaBubble = (page = 1, size = 500, filters = {}) =>
  request.get('/screen3/snore-apnea-bubble', {
    params: {
      page,
      size,
      gender: filters.gender || 'all',
      ageGroup: filters.ageGroup || 'all',
      bmiGroup: filters.bmiGroup || 'all'
    }
  })
