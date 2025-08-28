#include "utils.h"
#include <unistd.h>
#include <semaphore.h>
sem_t sem_server_ready;
sem_t sem_fin_hilo_cliente;

sem_t sem_fin_hilo_server;

sem_t sem_fin_peticiones;

t_log* server_log ;
t_log* client_log ;


int fd_server , fd_client;



void inicializar_log(t_log** log_new , char* log_name , char* name_descriptor);


void * hilo_server();

void * hilo_client();

void* atender_peticiones(void* fd_cliente_conectado);

void sleep_5_segundos_contador( t_log* logger) ;


int main(int argc, char *argv[]) {

	sem_init(&sem_server_ready, 0, 0);
	sem_init(&sem_fin_hilo_cliente, 0, 0);
	sem_init(&sem_fin_hilo_server, 0, 0);
	

	pthread_t server , client;


	pthread_create(&server, NULL, hilo_server, NULL);
	 
	sem_wait(&sem_server_ready); 

	pthread_create(&client, NULL, hilo_client, NULL);
	
	pthread_detach(server);
	pthread_detach(client);
	
	pthread_exit(0);
	sem_wait(&sem_fin_hilo_server); 
	

	
	// return 0;
}








void * hilo_client (){

	inicializar_log( &client_log , "client.log", "CLIENTE");

	log_info(client_log, "LOG INICIADO CON EXITO - CLIENTE");
	int fd_server_destino = crear_conexion("127.0.0.1","8015");


	for (size_t i = 0; i < 2; i++)
	{
		struct MyStructureMessage msg;

		msg.message_code = COD_1;
		msg.modulo_name = CPU;
		msg.request = INIT_PROCESO;
		msg.response = OK;
		msg.text = "MENSAJITO";

		// request

		enviar_struct(&msg,fd_server_destino);
		sleep_5_segundos_contador(client_log);
		
		log_info(client_log, 
			
				"PAQUETE ENVIADO: %d\n%d\n%d\n%d\n%s\n", 
					msg.message_code,
					msg.modulo_name,
					msg.request,
					msg.response,
					msg.text
			);
	}
	


	struct MyStructureMessage msg2;

		msg2.message_code = COD_1;
		msg2.modulo_name = CPU;
		msg2.request = END_PROC;
		msg2.response = OK;
		msg2.text = "MENSAJITO END_PROC";

		// request

		enviar_struct(&msg2,fd_server_destino);
		sleep_5_segundos_contador(client_log);
		
		log_info(client_log, 
			
				"PAQUETE ENVIADO: %d\n%d\n%d\n%d\n%s\n", 
					msg2.message_code,
					msg2.modulo_name,
					msg2.request,
					msg2.response,
					msg2.text
			);
	  
	sem_wait(&sem_fin_hilo_cliente);
}



void * hilo_server (){

	sem_init(&sem_fin_peticiones, 0, 0);

	inicializar_log(&server_log,"server.log","SERVER");	

  	log_info(server_log, "LOG INICIADO - SERVER");

  	char* puerto = "8015";
	
	fd_server = iniciar_servidor(puerto , server_log,"Server levantado OK");

	sem_post(&sem_server_ready);
	
	log_info(server_log, "SERVIDOR - Hilo iniciado");

			
			
		
				int fd_cliente_conectado = esperar_cliente(fd_server,server_log, "Cliente -  CONECTO AL SERVER");
				

			
				// Reservar memoria para el fd
				int* fd_ptr = malloc(sizeof(int));  		  // Pide 4 bytes de memoria
				*fd_ptr = fd_cliente_conectado;              // Almacena el valor 5 en esa memoria
				
				// free(fd_cliente_conectado);
				pthread_t thread_id_server;
				pthread_create(&thread_id_server, NULL, atender_peticiones, fd_ptr);
				
				sem_wait(&sem_fin_peticiones); 
				pthread_detach(thread_id_server);	

				
				pthread_exit(0);

			

}




void* atender_peticiones(void* fd_cliente_conectado){

	log_info(server_log,"HILO DE ATENCION DE PETICIONES");

	int fd_cliente = *((int*)fd_cliente_conectado);  // convertís el puntero
    
	free(fd_cliente_conectado); 
	
	while (true)
	{
	
	
		int cod_op = recibir_operacion(fd_cliente);

    switch (cod_op) {
        case MENSAJE:
            log_info(server_log,"NO SE ACEPTAN MENSAJES, SOLO PAQUETES, REVISE SU ESTRUCTURA");
            break;
        case PAQUETE:

		    log_info(server_log,"LLEGO UN PAQUETE");
             struct MyStructureMessage* msg_recibido = recibir_struct(fd_cliente);

			 log_info(server_log, 
			
				"%d\n%d\n%d\n%d\n%s\n", 
					msg_recibido->message_code,
					msg_recibido->modulo_name,
					msg_recibido->request,
					msg_recibido->response,
					msg_recibido->text
			);

			if (msg_recibido->request == END_PROC)
			{
				sem_post(&sem_fin_hilo_server);
				sem_post(&sem_fin_peticiones); 
				close(fd_cliente);
				log_info(server_log, "FINALIZANDO CONSULTA - MATO HILO");
				sem_post(&sem_fin_hilo_cliente);
				return NULL;
			}
		
			break;
	

		}
	}
	
	

}



void sleep_5_segundos_contador( t_log* logger) {
    for (int i = 1; i <= 5; i++) {
        log_info(logger,"[%d/5] ", i);
        fflush(stdout);  // Forzar impresión inmediata
        sleep(1);
    }
   
}



void inicializar_log(t_log** log_new , char* log_name , char* name_descriptor){

	char* logger_descriptor = string_from_format("LOGGER_%s", name_descriptor);
	*log_new = log_create( log_name, logger_descriptor, 1, LOG_LEVEL_INFO);
	if(*log_new == NULL){
		perror("Error al cargar el log");
		exit(EXIT_FAILURE);
	}
}

