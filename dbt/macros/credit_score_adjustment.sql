{% macro credit_score_adjustment(usage_pct_col) %}
    case
        when {{ usage_pct_col }} <= 10 then  15
        when {{ usage_pct_col }} <= 20 then  10
        when {{ usage_pct_col }} <= 30 then   5
        when {{ usage_pct_col }} <= 50 then  -5
        when {{ usage_pct_col }} <= 70 then -15
        else                                -25
    end
{% endmacro %}
