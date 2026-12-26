package com.sleepdashboard.correlation.dto;

import com.sleepdashboard.correlation.entity.ActivityLatency;
import com.sleepdashboard.correlation.entity.CorrelationMatrix;
import com.sleepdashboard.correlation.entity.TemperatureEfficiency;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;
import java.util.Map;

/**
 * 屏3"生活与环境因素关联分析"返回结构：
 * 全部基于 MySQL 真实数据表（ads_* 预聚合表或 dwd_sleep_detail 按人群切片实时 SQL 聚合），
 * 杜绝前端静态偏移或公式伪造。
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Screen3OverviewDTO {
    private List<CorrelationMatrix> correlationMatrix;
    private List<TemperatureEfficiency> temperatureEfficiency;
    private List<ActivityLatency> activityLatency;
    private List<Map<String, Object>> comfortMatrix;
    private long sampleCount;
}
