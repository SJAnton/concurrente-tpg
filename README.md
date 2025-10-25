# YPF Ruta
---

## Introducción

YPF Ruta es un sistema de pagos y control de gastos para empresas clientes de
YPF.

Cada una de las 1600 estaciones de servicio que se reparten a lo largo del país
ofrecen este servicio para agilizar el pago de los consumos de empresas mediante
la implementación de una tarjeta para cada conductor.

## Entidades


Los usuarios principales de este sistemas serán:

- **Conductor**: Es el que asiste a una estación de servicio y solicita la carga
de combustible. Cada uno tiene su propia tarjeta YPF Ruta que fue previamente
registrada por una empresa.

- **Empresa**: Empresa que contrata este servicio. Tiene que poder solicitar
tarjetas para sus empleados (que son conductores), opcionalmente asociarle un
presupuesto a cada tarjeta y a su cuenta global. Al final del mes, abonará todo
los consumos registrados. Además, podrá visualizar en *tiempo real* el consumo y
estado de cuenta.

- **Estación de servicio**: Brinda el servicio de carga de combustible e informa
al sistema cada operación. Por limitaciones de conexión, debe poder operar
offline.

Como entidades secundarias tenemos:

- **Surtidor**: Es el punto de contacto del conductor con la esción de servicio.
Un solo conductor puede utilizarlo a la vez. Cada estación de servicio cuenta
con una cantidad fija de surtidores. Registrará la carga de combustible asociada
a una tarjeta y se lo informará a la estación de servicio. Esta conexión siempre
será dentro de la LAN.

- **Hub**: Con el fin de limitar el tráfico y evitar alta latencia, se
implementarán entidades que actuarán como concentradores que agrupan estaciones
de servicio dentro de una región. Cada estación de servicio tendrá configurada
un hub principal y uno de backup para garantizar redundancia.

![topología estaciones hub servidor](topología-estaciones-hub-servidor.png)

La conexión desde la estación al hub será por WAN y para permitir operar de
manera offline, todas las operaciones se esribirán en un archivo de log (WAL).
En caso de perder conexión, se seguirá operando con el archivo y se enviarán
todas las operaciones juntas una vez recuperada. Durante ese tiempo se pueden
generar incumplimientos a los límites establecidos por los clientes. Se asume
que esto será excepcional y que los clientes están informados sobre este riesgo.

El mismo esquema se usará para la comunicación entre los hubs y el servidor
central.
