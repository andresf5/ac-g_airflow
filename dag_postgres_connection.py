"""
DAG para probar conexión a PostgreSQL en Airflow 2.9
Utiliza la conexión 'acyg_database' configurada en Airflow
"""

from datetime import datetime, timedelta
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Argumentos por defecto
default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

@dag(
    dag_id='test_postgres_connection',
    default_args=default_args,
    description='Prueba de conexión a PostgreSQL (acyg_database)',
    schedule='0 10 * * *',  # Ejecutar diariamente a las 10 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['postgres', 'test', 'database'],
)
def test_postgres_connection():
    """
    DAG que prueba la conexión a PostgreSQL y ejecuta queries básicas
    """
    
    @task()
    def probar_conexion_basica():
        """Prueba la conexión básica a PostgreSQL"""
        try:
            # Usar el PostgresHook con el conn_id configurado
            pg_hook = PostgresHook(postgres_conn_id='acyg_database')
            
            # Obtener la conexión
            conn = pg_hook.get_conn()
            cursor = conn.cursor()
            
            # Ejecutar query simple
            cursor.execute("SELECT version();")
            version = cursor.fetchone()
            
            print("✓ Conexión exitosa a PostgreSQL")
            print(f"  Host: 213.199.56.139")
            print(f"  Conn ID: acyg_database")
            print(f"  Versión: {version[0]}")
            
            cursor.close()
            conn.close()
            
            return {
                'status': 'success',
                'version': version[0],
                'host': '213.199.56.139'
            }
            
        except Exception as e:
            print(f"✗ Error en la conexión: {str(e)}")
            raise
    
    @task()
    def listar_bases_datos():
        """Lista todas las bases de datos disponibles"""
        try:
            pg_hook = PostgresHook(postgres_conn_id='acyg_database')
            
            query = """
                SELECT datname 
                FROM pg_database 
                WHERE datistemplate = false
                ORDER BY datname;
            """
            
            databases = pg_hook.get_records(query)
            
            print("✓ Bases de datos disponibles:")
            for db in databases:
                print(f"  - {db[0]}")
            
            return [db[0] for db in databases]
            
        except Exception as e:
            print(f"✗ Error listando bases de datos: {str(e)}")
            raise
    
    @task()
    def obtener_tablas():
        """Obtiene las tablas del schema público"""
        try:
            pg_hook = PostgresHook(postgres_conn_id='acyg_database')
            
            query = """
                SELECT table_schema, table_name, table_type
                FROM information_schema.tables
                WHERE table_schema = 'public'
                ORDER BY table_name;
            """
            
            tablas = pg_hook.get_records(query)
            
            if tablas:
                print(f"✓ Tablas encontradas en schema 'public': {len(tablas)}")
                for tabla in tablas[:10]:  # Mostrar primeras 10
                    print(f"  - {tabla[1]} ({tabla[2]})")
                
                if len(tablas) > 10:
                    print(f"  ... y {len(tablas) - 10} más")
            else:
                print("  No se encontraron tablas en el schema 'public'")
            
            return len(tablas)
            
        except Exception as e:
            print(f"✗ Error obteniendo tablas: {str(e)}")
            raise
    
    @task()
    def probar_query_personalizada():
        """Ejecuta una query personalizada de prueba"""
        try:
            pg_hook = PostgresHook(postgres_conn_id='acyg_database')
            
            # Query de información del servidor
            query = """
                SELECT 
                    current_database() as database,
                    current_user as user,
                    inet_server_addr() as server_ip,
                    pg_postmaster_start_time() as server_start_time,
                    pg_size_pretty(pg_database_size(current_database())) as database_size;
            """
            
            resultado = pg_hook.get_first(query)
            
            print("✓ Información del servidor PostgreSQL:")
            print(f"  Base de datos actual: {resultado[0]}")
            print(f"  Usuario: {resultado[1]}")
            print(f"  IP del servidor: {resultado[2]}")
            print(f"  Tiempo de inicio: {resultado[3]}")
            print(f"  Tamaño de BD: {resultado[4]}")
            
            return {
                'database': resultado[0],
                'user': resultado[1],
                'size': resultado[4]
            }
            
        except Exception as e:
            print(f"✗ Error en query personalizada: {str(e)}")
            raise
    
    @task()
    def generar_reporte(info_basica: dict, num_tablas: int, info_servidor: dict):
        """Genera un reporte consolidado de las pruebas"""
        print("\n" + "="*60)
        print("REPORTE DE PRUEBA DE CONEXIÓN POSTGRESQL")
        print("="*60)
        print(f"\n✓ Estado: EXITOSO")
        print(f"\nConexión:")
        print(f"  - Conn ID: acyg_database")
        print(f"  - Host: {info_basica['host']}")
        print(f"  - Tipo: postgres")
        print(f"\nServidor:")
        print(f"  - Base de datos: {info_servidor['database']}")
        print(f"  - Usuario: {info_servidor['user']}")
        print(f"  - Tamaño: {info_servidor['size']}")
        print(f"\nEstructura:")
        print(f"  - Tablas en 'public': {num_tablas}")
        print(f"\nVersiones:")
        print(f"  - PostgreSQL: {info_basica['version'][:50]}...")
        print("\n" + "="*60)
        
        return {'status': 'completed', 'timestamp': datetime.now().isoformat()}
    
    # Usar PostgresOperator para una query simple
    check_connection = PostgresOperator(
        task_id='check_postgres_version',
        postgres_conn_id='acyg_database',
        sql="SELECT 'Conexión PostgreSQL OK' as mensaje, NOW() as timestamp;",
    )
    
    # Definir el flujo de tareas
    check_connection >> probar_conexion_basica()
    
    info_basica = probar_conexion_basica()
    bases_datos = listar_bases_datos()
    num_tablas = obtener_tablas()
    info_servidor = probar_query_personalizada()
    
    # Todas las tareas deben completarse antes del reporte
    [info_basica, bases_datos, num_tablas, info_servidor] >> generar_reporte(info_basica, num_tablas, info_servidor)

# Instanciar el DAG
dag_instance = test_postgres_connection()