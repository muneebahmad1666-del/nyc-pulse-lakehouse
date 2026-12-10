{# The four TLC services. #}
select * from values
    (-1, 'unknown', 'Unknown'),
    (1, 'yellow', 'Yellow taxi'),
    (2, 'green', 'Green taxi'),
    (3, 'fhv', 'For-hire vehicle'),
    (4, 'fhvhv', 'High-volume for-hire vehicle')
as t(service_key, service_name, service_description)
