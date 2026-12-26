package com.sleepdashboard.correlation.service;

import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.sleepdashboard.correlation.dto.Screen3OverviewDTO;
import com.sleepdashboard.correlation.entity.ActivityLatency;
import com.sleepdashboard.correlation.entity.CorrelationMatrix;
import com.sleepdashboard.correlation.entity.SnoreApneaBubble;
import com.sleepdashboard.correlation.entity.TemperatureEfficiency;
import com.sleepdashboard.correlation.mapper.ActivityLatencyMapper;
import com.sleepdashboard.correlation.mapper.CorrelationMatrixMapper;
import com.sleepdashboard.correlation.mapper.TemperatureEfficiencyMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.Date;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class Screen3Service {

    private static final String[] CORR_FEATURES = {
            "caffeine_mg",
            "alcohol_units",
            "screen_time_before_bed_min",
            "activity_before_bed_min",
            "stress_score",
            "room_temperature_c",
            "room_humidity_pct",
            "ambient_noise_db",
            "bedtime_consistency_std_min",
            "sleep_score"
    };

    @Autowired
    private CorrelationMatrixMapper correlationMatrixMapper;
    @Autowired
    private TemperatureEfficiencyMapper temperatureEfficiencyMapper;
    @Autowired
    private ActivityLatencyMapper activityLatencyMapper;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    public Screen3OverviewDTO getOverview() {
        return getOverview("all", "all", "all");
    }

    public Screen3OverviewDTO getOverview(String gender, String ageGroup, String bmiGroup) {
        boolean unfiltered = isAll(gender) && isAll(ageGroup) && isAll(bmiGroup);
        FilterClause filter = buildFilterClause(gender, ageGroup, bmiGroup);

        Long cntObj = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM dwd_sleep_detail" + filter.whereSql,
                Long.class,
                filter.params.toArray()
        );
        long sampleCount = cntObj != null ? cntObj : 0L;

        List<CorrelationMatrix> corrList;
        List<TemperatureEfficiency> tempList;
        List<ActivityLatency> actList;

        if (unfiltered) {
            corrList = correlationMatrixMapper.selectList(null);
            tempList = temperatureEfficiencyMapper.selectList(null);
            actList = activityLatencyMapper.selectList(null);
        } else {
            corrList = computeFilteredCorrelation(filter);
            tempList = queryFilteredTemperatureEfficiency(filter);
            actList = queryFilteredActivityLatency(filter);
        }

        List<Map<String, Object>> comfortMatrix = queryComfortMatrix(filter);
        return new Screen3OverviewDTO(corrList, tempList, actList, comfortMatrix, sampleCount);
    }

    public Page<SnoreApneaBubble> getSnoreApneaBubble(int page, int size) {
        return getSnoreApneaBubble(page, size, "all", "all", "all");
    }

    public Page<SnoreApneaBubble> getSnoreApneaBubble(int page, int size, String gender, String ageGroup, String bmiGroup) {
        int safePage = Math.max(1, page);
        int safeSize = Math.min(1000, Math.max(1, size));
        int offset = (safePage - 1) * safeSize;

        FilterClause filter = buildFilterClause(gender, ageGroup, bmiGroup);
        String baseWhere = filter.whereSql.isEmpty()
                ? " WHERE spo2_min_pct IS NOT NULL AND apnea_risk_score IS NOT NULL AND snore_events IS NOT NULL"
                : filter.whereSql + " AND spo2_min_pct IS NOT NULL AND apnea_risk_score IS NOT NULL AND snore_events IS NOT NULL";

        Long totalObj = jdbcTemplate.queryForObject(
                "SELECT COUNT(1) FROM dwd_sleep_detail" + baseWhere,
                Long.class,
                filter.params.toArray()
        );
        long total = totalObj != null ? totalObj : 0L;

        List<Object> queryParams = new ArrayList<>(filter.params);
        queryParams.add(safeSize);
        queryParams.add(offset);

        String sql = "SELECT user_id, date_recorded, snore_events, spo2_min_pct, apnea_risk_score, gender, age, bmi " +
                "FROM dwd_sleep_detail" + baseWhere +
                " ORDER BY MOD(CRC32(CONCAT(user_id, date_recorded)), 10000), user_id LIMIT ? OFFSET ?";

        List<SnoreApneaBubble> records = jdbcTemplate.query(sql, (rs, rowNum) -> {
            SnoreApneaBubble b = new SnoreApneaBubble();
            b.setId((long) (offset + rowNum + 1));
            b.setUserId(rs.getString("user_id"));
            String dateStr = rs.getString("date_recorded");
            if (dateStr != null && dateStr.length() >= 10) {
                try {
                    b.setDateRecorded(Date.valueOf(dateStr.substring(0, 10)));
                } catch (IllegalArgumentException ignored) {}
            }
            b.setSnoreEvents(rs.getInt("snore_events"));
            b.setSpo2MinPct(rs.getDouble("spo2_min_pct"));
            b.setApneaRiskScore(rs.getInt("apnea_risk_score"));
            b.setGender(rs.getString("gender"));
            b.setAge(rs.getInt("age"));
            b.setBmi(rs.getDouble("bmi"));
            return b;
        }, queryParams.toArray());

        Page<SnoreApneaBubble> result = new Page<>(safePage, safeSize, total);
        result.setRecords(records);
        return result;
    }

    /**
     * 基于 dwd_sleep_detail 按真实样本计算 10×10 皮尔逊相关系数矩阵
     */
    private List<CorrelationMatrix> computeFilteredCorrelation(FilterClause filter) {
        String cols = String.join(", ", CORR_FEATURES);
        String sql = "SELECT " + cols + " FROM dwd_sleep_detail" + filter.whereSql;
        List<double[]> rows = jdbcTemplate.query(sql, (rs, rowNum) -> {
            double[] vals = new double[CORR_FEATURES.length];
            for (int i = 0; i < CORR_FEATURES.length; i++) {
                Object obj = rs.getObject(i + 1);
                if (obj == null) return null;
                vals[i] = ((Number) obj).doubleValue();
            }
            return vals;
        }, filter.params.toArray());

        List<double[]> valid = new ArrayList<>();
        for (double[] r : rows) {
            if (r != null) valid.add(r);
        }

        int m = CORR_FEATURES.length;
        int n = valid.size();
        double[] mean = new double[m];
        if (n > 0) {
            for (double[] r : valid) {
                for (int i = 0; i < m; i++) mean[i] += r[i];
            }
            for (int i = 0; i < m; i++) mean[i] /= n;
        }

        double[][] cov = new double[m][m];
        double[] var = new double[m];
        for (double[] r : valid) {
            for (int i = 0; i < m; i++) {
                double di = r[i] - mean[i];
                var[i] += di * di;
                for (int j = i; j < m; j++) {
                    cov[i][j] += di * (r[j] - mean[j]);
                }
            }
        }

        List<CorrelationMatrix> out = new ArrayList<>(m * m);
        long id = 1;
        for (int i = 0; i < m; i++) {
            for (int j = 0; j < m; j++) {
                double corr;
                if (i == j) {
                    corr = 1.0;
                } else {
                    double num = i < j ? cov[i][j] : cov[j][i];
                    double denom = Math.sqrt(var[i] * var[j]);
                    corr = (n > 1 && denom > 1e-12) ? (num / denom) : 0.0;
                    corr = Math.round(corr * 10000.0) / 10000.0;
                }
                CorrelationMatrix item = new CorrelationMatrix();
                item.setId(id++);
                item.setFeatureX(CORR_FEATURES[i]);
                item.setFeatureY(CORR_FEATURES[j]);
                item.setCorrValue(corr);
                out.add(item);
            }
        }
        return out;
    }

    private List<TemperatureEfficiency> queryFilteredTemperatureEfficiency(FilterClause filter) {
        String bucketExpr = "CASE " +
                "WHEN room_temperature_c < 16 THEN '<16' " +
                "WHEN room_temperature_c < 18 THEN '16-18' " +
                "WHEN room_temperature_c < 20 THEN '18-20' " +
                "WHEN room_temperature_c < 22 THEN '20-22' " +
                "WHEN room_temperature_c < 24 THEN '22-24' " +
                "WHEN room_temperature_c < 26 THEN '24-26' " +
                "ELSE '>=26' END";
        String where = filter.whereSql.isEmpty()
                ? " WHERE room_temperature_c IS NOT NULL AND sleep_efficiency_pct IS NOT NULL"
                : filter.whereSql + " AND room_temperature_c IS NOT NULL AND sleep_efficiency_pct IS NOT NULL";
        String sql = "SELECT " + bucketExpr + " AS temp_bucket, " +
                "ROUND(AVG(sleep_efficiency_pct), 2) AS avg_efficiency_pct, " +
                "COUNT(1) AS record_cnt " +
                "FROM dwd_sleep_detail" + where + " GROUP BY temp_bucket";

        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            TemperatureEfficiency te = new TemperatureEfficiency();
            te.setTempBucket(rs.getString("temp_bucket"));
            te.setAvgEfficiencyPct(rs.getDouble("avg_efficiency_pct"));
            te.setRecordCnt(rs.getLong("record_cnt"));
            return te;
        }, filter.params.toArray());
    }

    private List<ActivityLatency> queryFilteredActivityLatency(FilterClause filter) {
        String groupExpr = "CASE WHEN activity_before_bed_min > 0 THEN '有睡前运动' ELSE '无睡前运动' END";
        String where = filter.whereSql.isEmpty()
                ? " WHERE activity_before_bed_min IS NOT NULL AND sleep_latency_minutes IS NOT NULL"
                : filter.whereSql + " AND activity_before_bed_min IS NOT NULL AND sleep_latency_minutes IS NOT NULL";
        String sql = "SELECT " + groupExpr + " AS activity_group, " +
                "ROUND(AVG(sleep_latency_minutes), 2) AS avg_sleep_latency_minutes, " +
                "COUNT(1) AS record_cnt " +
                "FROM dwd_sleep_detail" + where + " GROUP BY activity_group";

        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            ActivityLatency al = new ActivityLatency();
            al.setActivityGroup(rs.getString("activity_group"));
            al.setAvgSleepLatencyMinutes(rs.getDouble("avg_sleep_latency_minutes"));
            al.setRecordCnt(rs.getLong("record_cnt"));
            return al;
        }, filter.params.toArray());
    }

    /**
     * 基于 dwd_sleep_detail 按卧室温度分桶 × 湿度分桶真实 SQL 聚合睡眠效率
     */
    private List<Map<String, Object>> queryComfortMatrix(FilterClause filter) {
        String tempExpr = "CASE " +
                "WHEN room_temperature_c < 18 THEN '<18℃' " +
                "WHEN room_temperature_c < 20 THEN '18-20℃' " +
                "WHEN room_temperature_c < 22 THEN '20-22℃' " +
                "WHEN room_temperature_c < 24 THEN '22-24℃' " +
                "WHEN room_temperature_c < 26 THEN '24-26℃' " +
                "ELSE '>=26℃' END";
        String humExpr = "CASE " +
                "WHEN room_humidity_pct < 40 THEN '<40%' " +
                "WHEN room_humidity_pct < 50 THEN '40-50%' " +
                "WHEN room_humidity_pct < 60 THEN '50-60%' " +
                "WHEN room_humidity_pct < 70 THEN '60-70%' " +
                "ELSE '>=70%' END";
        String where = filter.whereSql.isEmpty()
                ? " WHERE room_temperature_c IS NOT NULL AND room_humidity_pct IS NOT NULL AND sleep_efficiency_pct IS NOT NULL"
                : filter.whereSql + " AND room_temperature_c IS NOT NULL AND room_humidity_pct IS NOT NULL AND sleep_efficiency_pct IS NOT NULL";

        String sql = "SELECT " + tempExpr + " AS temp_bucket, " +
                humExpr + " AS hum_bucket, " +
                "ROUND(AVG(sleep_efficiency_pct), 2) AS avg_efficiency_pct, " +
                "COUNT(1) AS record_cnt " +
                "FROM dwd_sleep_detail" + where + " GROUP BY temp_bucket, hum_bucket";

        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("tempBucket", rs.getString("temp_bucket"));
            m.put("humBucket", rs.getString("hum_bucket"));
            m.put("avgEfficiencyPct", rs.getDouble("avg_efficiency_pct"));
            m.put("recordCnt", rs.getLong("record_cnt"));
            return m;
        }, filter.params.toArray());
    }

    private boolean isAll(String v) {
        return v == null || v.trim().isEmpty() || "all".equalsIgnoreCase(v.trim());
    }

    private FilterClause buildFilterClause(String gender, String ageGroup, String bmiGroup) {
        List<String> clauses = new ArrayList<>();
        List<Object> params = new ArrayList<>();

        if (!isAll(gender)) {
            String g = gender.trim().toLowerCase();
            if ("male".equals(g) || "female".equals(g)) {
                clauses.add("LOWER(gender) = ?");
                params.add(g);
            }
        }
        if (!isAll(ageGroup)) {
            String a = ageGroup.trim().toLowerCase();
            if ("young".equals(a)) {
                clauses.add("age < 30");
            } else if ("middle".equals(a)) {
                clauses.add("age >= 30 AND age <= 50");
            } else if ("senior".equals(a)) {
                clauses.add("age > 50");
            }
        }
        if (!isAll(bmiGroup)) {
            String b = bmiGroup.trim().toLowerCase();
            if ("normal".equals(b)) {
                clauses.add("bmi < 24");
            } else if ("overweight".equals(b)) {
                clauses.add("bmi >= 24");
            }
        }

        String whereSql = clauses.isEmpty() ? "" : " WHERE " + String.join(" AND ", clauses);
        return new FilterClause(whereSql, params);
    }

    private static class FilterClause {
        final String whereSql;
        final List<Object> params;

        FilterClause(String whereSql, List<Object> params) {
            this.whereSql = whereSql;
            this.params = params;
        }
    }
}
