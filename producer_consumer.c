#include <stdio.h>
#include <unistd.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <signal.h>


// the Q is not actually a queue here , it works like a stack, but that does not matter much here
// we are just trying to implement the producer-consumer solution here


// to gracefully handler ctrl+c
void sigint_handler(int signum){

	if(signum==SIGINT){
		printf("\nterminating\n");
		exit(0);
	}
}

typedef struct Q{
	
	int* arr;
	int ind;
	int size;
	pthread_mutex_t mutex;
	pthread_cond_t cond;

}Q;

void initialise(Q* q, int capacity){
	
	q->size = capacity;
	q->arr= calloc(sizeof(int),capacity);
	q->ind=-1;
	
	pthread_mutex_init(&(q->mutex),NULL);
	pthread_cond_init(&(q->cond), NULL);
}

int isEmpty(Q* q){
	return q->ind==-1;
}

int isFull(Q* q){
	return q->ind==(q->size)-1;
}


void produce(Q* q){

	if(isFull(q)){
		printf("the queue is already full\n");
		return;
	}
	
	q->ind++;
	q->arr[q->ind]=1;
	
}

void consume(Q* q){

	if(isEmpty(q)){
		printf("the queue is already empty, cannot consume..\n");
		return;
	}
	
	q->arr[q->ind]=0;
	q->ind--;
}


Q* q;		// pointer to Q type data structure that holds all my resources


// consumer function
void* consumeFunc(void* arg){
	
	Q* q = (Q*)arg;
	
	pthread_mutex_lock(&(q->mutex));
	
	while(isEmpty(q)){
		printf("the queue is empty so thread %d is waiting right now\n", (int)pthread_self());
		pthread_cond_wait(&(q->cond), &(q->mutex));
	}
	
	//while(!isEmpty(q)){		// adding this while loop will starve the other threads for an unncecessarily long time
	
	printf("thread %d is now consuming resources from the queue\n",(int)pthread_self());
	consume(q);
	
	//}
	
	pthread_cond_broadcast(&(q->cond));
	
	pthread_mutex_unlock(&(q->mutex));
	
	return NULL;
}


// producer function

void* produceFunc(void* arg){

	Q* q = (Q*)arg;


	pthread_mutex_lock(&(q->mutex));
	
	while(isFull(q)){
		printf("thread %d cannot produce resources right now as the queue is already full\n", (int)pthread_self());
		pthread_cond_wait(&(q->cond), &(q->mutex));
	}	
	
	//while(!isFull(q)){		// adding this while loop will starve the other threads for an unncecessarily long time
	
	printf("thread %d is now producing resources for the queue\n",(int)pthread_self());
	produce(q);
	
	//}
	
	pthread_cond_broadcast(&(q->cond));
	
	pthread_mutex_unlock(&(q->mutex));
	
	return NULL;
}

int main(){

	signal(SIGINT, sigint_handler);
	
	q = (Q*)malloc(sizeof(Q));		// make the object
	memset(q, 0, sizeof(Q));			// memset it to 0
	
	initialise(q, 5);				// initialise all the variables, the mutex and the conditional varible
		
	pthread_t thread[20];			// my threads
	
	
	for(int i=0; i<20; i++){
	
		// first 2 will be consumers and next two will be producers
		
		if(i<10){				
			pthread_create(&thread[i], NULL, &consumeFunc, q);
		}
		else{
			pthread_create(&thread[i], NULL, &produceFunc, q);
		}
	}
	
	
	
	for(int i=0; i<20; i++){
		pthread_join(thread[i], NULL);
	}
	
	
	
	pthread_cond_destroy(&q->cond);
	pthread_mutex_destroy(&q->mutex);
	
	free(q);
	
	
	
	return 0;
}





