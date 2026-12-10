{# The five boroughs, shared by 311, permits and (through dim_zone) the taxi trips. -1 = Unknown. #}
select * from values
    (-1, 'Unknown'),
    (1, 'Bronx'),
    (2, 'Brooklyn'),
    (3, 'Manhattan'),
    (4, 'Queens'),
    (5, 'Staten Island')
as t(borough_key, borough_name)
