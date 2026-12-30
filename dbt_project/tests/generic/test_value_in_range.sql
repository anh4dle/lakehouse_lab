{% test value_in_range(model, column_name, min_value=none, max_value=none, inclusive=true) %}
{#
    Reusable numeric bounds test (works with Trino + Iceberg).
    Returns offending rows where the value falls outside [min_value, max_value].
    NOTE: Uses `is not none` so boundary value 0 is handled properly.
#}
select
    *
from {{ model }}
where {{ column_name }} is not null
  and (
      {% if min_value is not none %}
          {% if inclusive %}
              {{ column_name }} < {{ min_value }}
          {% else %}
              {{ column_name }} <= {{ min_value }}
          {% endif %}
      {% else %}
          1 = 0
      {% endif %}
      or
      {% if max_value is not none %}
          {% if inclusive %}
              {{ column_name }} > {{ max_value }}
          {% else %}
              {{ column_name }} >= {{ max_value }}
          {% endif %}
      {% else %}
          1 = 0
      {% endif %}
  )
{% endtest %}
