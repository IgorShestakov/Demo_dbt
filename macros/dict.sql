{% macro translate_status(field) %}

    CASE {{ field }}
        WHEN 'created'     THEN 'Создан'
        WHEN 'approved'    THEN 'Подтверждён'
        WHEN 'invoiced'    THEN 'Выставлен счёт'
        WHEN 'processing'  THEN 'В обработке'
        WHEN 'shipped'     THEN 'Отправлен'
        WHEN 'delivered'   THEN 'Доставлен'
        WHEN 'canceled'    THEN 'Отменён'
        WHEN 'unavailable' THEN 'Недоступен'
        ELSE 'Неизвестный статус'
    END

{% endmacro %}