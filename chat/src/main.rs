use chat::chat::Chat;
use client::client::Client;
use crossbeam_channel::unbounded;
use crossbeam_channel::{select_biased, Receiver, Sender};
use eframe::egui;
use log::info;
use postcard::to_allocvec;
use rust_roveri_api::ClientCommand;
use rust_roveri_api::ContentResponse;
use rust_roveri_api::ContentType;
use rust_roveri_api::{ContentId, FloodId, FragmentId, GuiMessage, SessionId};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::thread;
use wg_2024::controller::{DroneCommand, DroneEvent};
use wg_2024::network::{NodeId, SourceRoutingHeader};
use wg_2024::packet::{
    Ack, FloodRequest, FloodResponse, Fragment, Nack, NackType, NodeType, Packet, PacketType,
    FRAGMENT_DSIZE,
};
use rust_roveri_api::ServerCommand;
use rust_roveri_api::ServerEvent;
use rust_roveri::RustRoveri;
use server::Server;
use rust_roveri_api::ServerType;
use wg_2024::drone::Drone;
use postcard::from_bytes;
use std::time::Duration;
use std::path::PathBuf;
use rust_roveri_api::ChatRequest;
use rust_roveri_api::ChatResponse;

fn main() {
    // Create chat channels 1
    let (message_sender_tx_1, message_sender_rx_1) = unbounded();
    let (message_receiver_tx_1, message_receiver_rx_1) = unbounded();

    // Create chat channels 2
    let (message_sender_tx_2, message_sender_rx_2) = unbounded();
    let (message_receiver_tx_2, message_receiver_rx_2) = unbounded();

    // Create client 1 channels
    const CLIENT_1_ID: NodeId = 71;
    let (packet_recv_tx_client_1, packet_recv_rx_client_1) = unbounded::<Packet>();
    let (command_recv_tx_client_1, command_recv_rx_client_1) = unbounded::<ClientCommand>();

    // Create client 2 channels
    const CLIENT_2_ID: NodeId = 72;
    let (packet_recv_tx_client_2, packet_recv_rx_client_2) = unbounded::<Packet>();
    let (command_recv_tx_client_2, command_recv_rx_client_2) = unbounded::<ClientCommand>();

    // Create drone 1 channels
    const DRONE_1_ID: NodeId = 73;
    let (controller_send_tx_1, _controller_send_rx_1) = unbounded::<DroneEvent>();
    let (controller_recv_tx_1, controller_recv_rx_1) = unbounded::<DroneCommand>();
    let (packet_recv_tx_1, packet_recv_rx_1) = unbounded::<Packet>();

    // Create server channels
    const SERVER_ID: NodeId = 74;
    let (packet_recv_tx_server, packet_recv_rx_server) = unbounded::<Packet>();
    let (s00, r01) = unbounded::<ServerCommand>();
    let (s10, r11) = unbounded::<ServerEvent>();

    // Create client 1
    let mut client_1 = Client::new(
        CLIENT_1_ID,
        packet_recv_rx_client_1,
        command_recv_rx_client_1,
        message_sender_rx_1,
        message_receiver_tx_1,
    );
    client_1.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
    let client_1_handle = thread::spawn(move || {
        client_1.run();
    });

    // Create client 2
    let mut client_2 = Client::new(
        CLIENT_2_ID,
        packet_recv_rx_client_2,
        command_recv_rx_client_2,
        message_sender_rx_2,
        message_receiver_tx_2,
    );
    client_2.add_drone(DRONE_1_ID, packet_recv_tx_1.clone());
    let client_2_handle = thread::spawn(move || {
        client_2.run();
    });

    // Create drone 1
    let packet_send_1 = HashMap::new();
    let mut drone_1 = RustRoveri::new(
        DRONE_1_ID,
        controller_send_tx_1,
        controller_recv_rx_1,
        packet_recv_rx_1.clone(),
        packet_send_1,
        0.0,
    );
    let handle_1 = thread::spawn(move || drone_1.run());
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
                CLIENT_1_ID,
                packet_recv_tx_client_1.clone(),
        ))
        .expect("Cant add client 1 to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
                CLIENT_2_ID,
                packet_recv_tx_client_2.clone(),
        ))
        .expect("Cant add client 2 to drone 1 neighbors");
    controller_recv_tx_1
        .send(DroneCommand::AddSender(
                SERVER_ID,
                packet_recv_tx_server.clone(),
        ))
        .expect("Cant add client to drone 1 neighbors");

    // Create server
    let mut server = Server::new(SERVER_ID, r01, packet_recv_rx_server, s10, ServerType::Chat);
    let server_handle = thread::spawn(move || {
        server.run();
    });
    s00.send(ServerCommand::AddDrone(
            DRONE_1_ID,
            packet_recv_tx_1.clone(),
    ));
    s00.send(ServerCommand::SetMediaPath(PathBuf::from("/tmp/")));

    // LIST
    //let request = ContentRequest::List;
    //message_sender_tx.send((SERVER_ID, to_allocvec(&request).unwrap()));
    //let (id, data) = message_receiver_rx.recv().unwrap();
    //if let Ok(ContentResponse::List(names)) = from_bytes::<ContentResponse>(&data) {
    //    println!("{:?}", names);
    //}

    // CONTENT
    //let request = ContentRequest::Content("ciao.txt".to_string());
    //message_sender_tx.send((SERVER_ID, to_allocvec(&request).unwrap()));
    //let (id, data) = message_receiver_rx.recv().unwrap();
    //if let Ok(ContentResponse::Content(name, ctype, bytes)) =
    //    from_bytes::<ContentResponse>(&data)
    //{
    //    let text = String::from_utf8(bytes.to_vec()).unwrap();
    //    println!("{}", text);
    //}

    // REGISTER
    //let request = ChatRequest::Register("ciao".to_string(), "ciao".to_string());
    //message_sender_tx_1.send((SERVER_ID, to_allocvec(&request).unwrap()));
    //let (id, data) = message_receiver_rx_1.recv().unwrap();
    //if let Ok(response) = from_bytes::<ChatResponse>(&data)
    //{
    //    println!("{:?}", response);
    //}

    //command_recv_tx_client.send(ClientCommand::Crash);

    //thread::sleep(Duration::from_millis(100));
    //assert!(client_handle.join().is_ok());

    let mut chat = Chat::new();
    chat.add_client(message_sender_tx_1, message_receiver_rx_1);
    chat.add_client(message_sender_tx_2, message_receiver_rx_2);
    let options = eframe::NativeOptions::default();
    eframe::run_native("Chat", options, Box::new(|cc| Ok(Box::new(chat))));
}
